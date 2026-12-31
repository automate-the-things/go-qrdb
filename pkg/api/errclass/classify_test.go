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

package errclass

import (
	"context"
	"errors"
	"fmt"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/certenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// wrapped hides a sample behind one layer of wrapping with an Error method
// of its own. Table rows match through errors.As / errors.Is, so a condition
// that is only recognised unwrapped would be inert in production, where every
// handler wraps; and a zero-valued sample's own Error method may dereference
// a nil cause.
type wrapped struct{ inner error }

func (w wrapped) Error() string { return "wrapped sample" }
func (w wrapped) Unwrap() error { return w.inner }

// minimumRules is a discovery floor: every assertion below is inside a loop
// over the table, and an empty loop reports success.
const minimumRules = 200

func TestRules_DiscoveryFloor(t *testing.T) {
	if RuleCount() < minimumRules {
		t.Fatalf("the table has %d rows, under the floor of %d: a loop over it proves nothing", RuleCount(), minimumRules)
	}
}

// TestRules_EverySampleIsClaimedByItsOwnRow: a row whose own sample it does
// not recognise is a row nothing exercises.
func TestRules_EverySampleIsClaimedByItsOwnRow(t *testing.T) {
	for _, r := range rules {
		if r.name == classedRule.name {
			continue // Classed types live in the transport packages.
		}
		if len(r.samples) == 0 {
			t.Errorf("row %s has no sample", r.name)
		}
		for _, s := range r.samples {
			if _, ok := r.classify(wrapped{s}); !ok {
				t.Errorf("row %s does not recognise its own sample %T", r.name, s)
			}
		}
	}
}

// TestRules_AreNotShadowed feeds every row's samples back through Classify,
// wrapped. A row answered by an EARLIER row with a different class can never
// fire, and its position — not a decision — would be what classifies that
// condition. This is the ordering guard the per-family ladders never had.
func TestRules_AreNotShadowed(t *testing.T) {
	for _, c := range Conditions() {
		if got := Classify(wrapped{c.Sample}); got != c.Want {
			t.Errorf("row %s (%T) is shadowed: Classify says %s, the row says %s", c.Row, c.Sample, got, c.Want)
		}
	}
}

// TestRules_NamesAreUnique: two rows for one type or sentinel means the second
// is dead, and whichever an editor changes may be the wrong one.
func TestRules_NamesAreUnique(t *testing.T) {
	seen := make(map[string]bool)
	for _, r := range rules {
		if seen[r.name] {
			t.Errorf("row %s appears twice", r.name)
		}
		seen[r.name] = true
	}
}

func TestClassify_NilIsUnclassified(t *testing.T) {
	if got := Classify(nil); got != Unclassified {
		t.Errorf("Classify(nil) = %s, want unclassified", got)
	}
}

func TestClassify_UnknownIsUnclassified(t *testing.T) {
	if got := Classify(errors.New("nobody typed this")); got != Unclassified {
		t.Errorf("got %s, want unclassified", got)
	}
}

// TestClassify_DominantRulesWinThroughWrappers pins the orderings the per-family
// ladders each spelled out by hand, and the wrapper-over-cause cases the
// ordered table exists to get right.
func TestClassify_DominantRulesWinThroughWrappers(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"closed store inside a propose failure", &service.ProposeError{Err: storage.ErrStorageClosed}, Unavailable},
		{"closed store inside a read failure", &service.ReadError{Err: storage.ErrStorageClosed}, Unavailable},
		{"failed rollback of a taken username", &user.IndexCompensationError{Op: "create", Cause: &user.UsernameExistsError{Username: "ada"}}, DataLoss},
		{"a generic wrapper reports what it wraps", &service.BatchError{Err: &service.KeyNotFoundError{Key: "k"}}, NotFound},
		{"a generic wrapper alone is a fault", &service.ProposeError{Err: errors.New("raft")}, Internal},
		// Wrapper over cause: the rows below each pin that the OUTER condition
		// is the one reported, because it is the more serious or the more
		// specific fact, even though errors.As would find the cause too.
		{"failed rollback over a lost concurrent update", &user.IndexCompensationError{Op: "update", Cause: &user.ConcurrentUpdateError{}}, DataLoss},
		{"unrecorded audit decision over a missing key", &audit.GateError{Component: "authorize", Err: &service.KeyNotFoundError{Key: "k"}}, Unavailable},
		{"sealed tenant inside a user store error", &user.StoreError{Op: "get", Err: tenant.ErrTenantSealed}, Unavailable},
		{"tenant update lost to concurrent writers", &tenant.ConcurrentUpdateError{TenantID: "acme", Attempts: 8}, Aborted},
		{"cross-tenant refusal inside a user store error", &user.StoreError{Op: "get", Err: &tenant.CrossTenantDeniedError{}}, PermissionDenied},
		{"delegation refused", &service.DelegationDeniedError{Reason: "a delegated caller cannot delegate"}, PermissionDenied},
		{"no standing delegation policy", &service.DelegationPolicyNotFoundError{TenantID: "acme", Principal: "billing"}, NotFound},
		{"closed store inside a time-series failure", &service.TimeSeriesError{Op: "write", Err: storage.ErrStorageClosed}, Unavailable},
		// A node re-sealed at runtime: go-quicraft refuses every store read
		// and write with its own sentinel, which is not seal.ErrSealed.
		{"re-sealed node barrier, bare", seal.ErrBarrierSealed, Unavailable},
		{"re-sealed node barrier inside a read failure", &service.ReadError{Err: seal.ErrBarrierSealed}, Unavailable},
		{"re-sealed node barrier inside a propose failure", &service.ProposeError{Err: seal.ErrBarrierSealed}, Unavailable},
		{"re-sealed node barrier inside a user store error", &user.StoreError{Op: "get", Err: seal.ErrBarrierSealed}, Unavailable},
		{"re-sealed node barrier under the user lookup", &authmw.BarrierSealedError{Err: seal.ErrBarrierSealed}, Unavailable},
		{"registration refused over a missing provider", &service.EmbeddingProviderRegistrationError{Provider: "p", Cause: &service.EmbeddingProviderNotFoundError{Provider: "p"}}, AlreadyExists},
		{"unresolvable reclaim store over a missing tenant", &service.ReclaimStoreUnavailableError{TenantID: "t", Err: &service.TenantNotFoundError{TenantID: "t"}}, Unavailable},
		{"a propose that failed because the caller gave up", &service.ProposeError{Err: context.DeadlineExceeded}, DeadlineExceeded},
		{"a read canceled by the caller", &service.ReadError{Err: context.Canceled}, Canceled},
		{"a typed condition carrying a context cause stays itself", &service.CapabilityUnsupportedError{Message: "x"}, Unimplemented},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// TestClassify_RaftTransientConditionsAreRetryable pins that a propose or
// read the consensus layer refused for a condition that clears on its own is
// answered as retryable rather than as a server fault.
func TestClassify_RaftTransientConditionsAreRetryable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"a propose canceled", &service.ProposeError{Err: quicraft.ErrCanceled}, Canceled},
		{"a placement list whose read timed out", &placement.StoreError{Op: "list", Err: &service.ReadError{Err: quicraft.ErrTimeout}}, Unavailable},
		{"a propose under rate limiting", &service.ProposeError{Err: quicraft.ErrSystemBusy}, Unavailable},
		{"a propose dropped before the log", &service.ProposeError{Err: quicraft.ErrDropped}, Unavailable},
		{"a read on a shard still starting", &service.ReadError{Err: quicraft.ErrShardNotReady}, Unavailable},
		{"a read before the leader committed in its term", &service.ReadError{Err: quicraft.ErrReadIndexNotReady}, Unavailable},
		{"a propose on a replica that is not the leader", &service.ProposeError{Err: quicraft.ErrNotLeader}, Unavailable},
		{"a permanent consensus failure stays a fault", &service.ProposeError{Err: quicraft.ErrShardNotFound}, Internal},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// maybeAppliedNotLeader is what go-quicraft delivers to a proposal or config
// change already in the log when its leader steps down: the service layer
// keeps it out of *service.NotLeaderError, since the entry may still commit.
func maybeAppliedNotLeader() error {
	return &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{ShardID: 1}}
}

// TestClassify_RaftTimeoutIsUnavailable: a request Raft timed out -- most
// often a proposal or read that met an election, or a leader still settling
// its term -- is retryable, whatever wrapper carried it. Before, the wrapper's
// own Internal row claimed it, and a 500 told the caller the node was broken.
// The collection write whose outcome is unknown stays a server fault: that
// row is about what the caller must not assume, not about why it failed.
// A leader stepping down under a proposal already in its log is the same
// election met mid-request, and the same class.
func TestClassify_RaftTimeoutIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"bare", quicraft.ErrTimeout, Unavailable},
		{"inside a propose failure", &service.ProposeError{Err: quicraft.ErrTimeout}, Unavailable},
		{"inside a read failure", &service.ReadError{Err: quicraft.ErrTimeout}, Unavailable},
		{"inside a batch failure", &service.BatchError{Err: quicraft.ErrTimeout}, Unavailable},
		{"inside a tenant store read", &tenant.StoreError{Op: "get", Err: &service.ReadError{Err: quicraft.ErrTimeout}}, Unavailable},
		{"a leader stepping down under a proposal", &service.ProposeError{Err: maybeAppliedNotLeader()}, Unavailable},
		{"a leader stepping down under a member change", &service.MembershipError{Op: "add", Err: maybeAppliedNotLeader()}, Unavailable},
		{"a caller's own deadline is still its own", &service.ProposeError{Err: context.DeadlineExceeded}, DeadlineExceeded},
		{"another Raft failure is still a fault", &service.ProposeError{Err: quicraft.ErrRejected}, Internal},
		{"a propose that may still commit", &service.ProposeError{Err: &quicraft.MaybeAppliedError{Err: quicraft.ErrTimeout}}, Unavailable},
		{"a user write whose raft wait ran out", &user.StoreError{Op: "create", Err: &service.ProposeError{Err: quicraft.ErrTimeout}}, Unavailable},
		{"a failed rollback over a raft timeout stays itself", &user.IndexCompensationError{Op: "create", Cause: quicraft.ErrTimeout}, DataLoss},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// TestClassify_LeadershipUnderAuthIsUnavailableNotItsWrapper pins how the
// auth classifier's election rule (go-qrdb#1280) meets this table: an
// authenticator's verdict beside an election is Unavailable on every
// transport, while a dominant wrapper over the same election -- a failed
// rollback -- keeps its own class rather than becoming a retryable 503.
func TestClassify_LeadershipUnderAuthIsUnavailableNotItsWrapper(t *testing.T) {
	notLeader := &service.NotLeaderError{ShardID: 1}
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"an election beside an authentication refusal", errors.Join(auth.ErrUnauthenticated, notLeader), Unavailable},
		{"an election beside an authorization refusal", errors.Join(auth.ErrUnauthorized, notLeader), Unavailable},
		{"an election under an auth chain", &authmw.AuthChainError{Err: notLeader}, Unavailable},
		{"a failed rollback over an election", &user.IndexCompensationError{Op: "create", Cause: notLeader}, DataLoss},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// TestClassify_ClusterMigNotLeaderIsUnavailable pins the cluster
// enable-encryption coordinator's not-leader refusal to Unavailable, as
// quicraft.ErrNotLeader is: an election in progress is a retryable condition,
// never the 500 it reached a client as before it had a row (main red, run
// 56290).
func TestClassify_ClusterMigNotLeaderIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"the bare sentinel", clustermig.ErrNotLeader},
		{"wrapped by a caller", wrapped{clustermig.ErrNotLeader}},
	} {
		if got := Classify(tc.err); got != Unavailable {
			t.Errorf("%s: Classify = %v, want Unavailable", tc.name, got)
		}
	}
}

func TestClassify_DatabaseCreateTimeoutIsRetryableWhateverItWraps(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"a propose that timed out", &service.ProposeError{Err: quicraft.ErrTimeout}},
		{"a step that met the deadline itself", context.DeadlineExceeded},
		{"a permanent consensus failure met after the deadline", &service.ProposeError{Err: quicraft.ErrShardNotFound}},
	} {
		err := &service.DatabaseCreateTimeoutError{Name: "app", Err: tc.cause}
		if got := Classify(err); got != Unavailable {
			t.Errorf("%s: got %s, want %s", tc.name, got, Unavailable)
		}
	}
}

// TestClassify_ShardPausedIsUnavailable: a shard the seal paused refuses with
// ErrShardPaused, and the node serves again once it is unsealed, so the
// refusal is Unavailable however a service wraps it, never the wrappers'
// Internal.
func TestClassify_ShardPausedIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"bare", quicraft.ErrShardPaused, Unavailable},
		{"inside a propose failure", &service.ProposeError{Err: quicraft.ErrShardPaused}, Unavailable},
		{"inside a read failure", &service.ReadError{Err: quicraft.ErrShardPaused}, Unavailable},
		{"inside a batch failure", &service.BatchError{Err: quicraft.ErrShardPaused}, Unavailable},
		{"inside a tenant store read", &tenant.StoreError{Op: "get", Err: &service.ReadError{Err: quicraft.ErrShardPaused}}, Unavailable},
		{"a stopped shard is still a fault", &service.ProposeError{Err: quicraft.ErrShardNotFound}, Internal},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// TestClassify_ServiceConditionsTheTableOnceMissed pins service conditions
// that reached every transport as an internal fault because no row named
// them: a duplicate registration, an unwired manager, a retryable timeout and
// a refused migration are each something the caller can act on.
func TestClassify_ServiceConditionsTheTableOnceMissed(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"duplicate embedding provider", &service.EmbeddingProviderAlreadyRegisteredError{Name: "p"}, AlreadyExists},
		{"database barrier manager not wired", &service.BarrierManagerNotConfiguredError{}, Unimplemented},
		{"reclaim store unresolvable", &service.ReclaimStoreUnavailableError{TenantID: "t", Err: errors.New("resolver")}, Unavailable},
		{"leader transfer did not complete", &service.LeaderTransferTimeoutError{ShardID: 1}, Unavailable},
		{"leader transfer to a named replica did not complete", &service.LeaderTransferTimeoutError{ShardID: 1, FromReplicaID: 1, ToReplicaID: 2}, Unavailable},
		{"leader transfer on an unknown shard", &service.UnknownShardError{ShardID: 9}, NotFound},
		{"leader transfer to an unknown replica", &service.UnknownReplicaError{ShardID: 1, ReplicaID: 9}, NotFound},
		{"leader transfer to an observer", &service.LeaderTransferTargetError{ShardID: 1, ReplicaID: 4, Reason: "observer"}, FailedPrecondition},
		{"leader transfer not supported by the admin service", &service.LeaderTransferUnsupportedError{}, Unimplemented},
		{"shard snapshot export timed out", &service.ShardSnapshotTimeoutError{ShardID: 1}, Unavailable},
		{"platform backup of a strict tenant's shard", &service.BackupStrictTenantError{ShardID: 1000}, PermissionDenied},
		{"platform backup of a shard whose tenant is gone", &service.BackupShardOwnerUnresolvedError{ShardID: 1000, Err: tenant.ErrTenantNotFound}, PermissionDenied},
		{"standalone backup restored on a raft node", &service.BackupRunModeMismatchError{BackupID: "b", BackupMode: service.BackupRunModeStandalone, NodeMode: service.BackupRunModeRaft}, FailedPrecondition},
		{"shard ids on a standalone node", &service.BackupAddressingModeError{Field: "shard_ids", Mode: service.BackupRunModeStandalone}, InvalidArgument},
		{"factor migration left records behind", &service.FactorMigrationRefusedError{}, FailedPrecondition},
		{"barrier verb on a seal-disabled node", &service.SealDisabledError{Op: "barrier seal"}, FailedPrecondition},
		{"credential store for a tenant without a dedicated barrier", &service.NoTenantCredentialStoreError{TenantID: "t"}, FailedPrecondition},
		{"database store keeps no compaction policy", &service.CompactionPolicyUnavailableError{Database: "d"}, Unprocessable},
		{"node keyspace compaction not composed", &service.NodeCompactionUnavailableError{}, Unprocessable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// A NaN or non-number scan bound on a numeric index is the caller's mistake.
// The index service returns it inside ReadError, whose own row is a server
// fault, so the bound's row must win through that wrapper.
func TestClassify_NumericScanBoundIsInvalidArgument(t *testing.T) {
	bound := &index.InvalidNumericBoundError{IndexName: "db.Member.Age", Op: "start", Value: []byte("NaN")}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"bare", bound},
		{"inside ReadError", &service.ReadError{Err: bound}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != InvalidArgument {
				t.Errorf("got %s, want %s", got, InvalidArgument)
			}
		})
	}
	if got := Classify(&service.ReadError{Err: errors.New("disk")}); got != Internal {
		t.Errorf("a read fault is still a fault: got %s, want %s", got, Internal)
	}
}

// TestClassify_LockErrors pins every lock error's class: a malformed request
// (empty key, non-positive TTL) is the caller's to fix, not a server fault,
// and the typed outcomes keep the classes every transport maps them by.
func TestClassify_LockErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"empty key", lock.ErrEmptyKey, InvalidArgument},
		{"non-positive TTL", lock.ErrInvalidTTL, InvalidArgument},
		{"held by another holder", &lock.LockHeldError{Key: "k", HolderID: "other"}, Aborted},
		{"stale fencing token", &lock.NotLockHolderError{Key: "k", ExpectedToken: 1, ActualToken: 2}, PermissionDenied},
		{"not locked", &lock.LockNotFoundError{Key: "k"}, NotFound},
		{"unlock contended", lock.ErrUnlockContended, Aborted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
	if got := Classify(errors.New("lock: key must not be empty")); got == InvalidArgument {
		t.Errorf("an unrelated error with the sentinel's text must not match it: got %s", got)
	}
}

// TestClassify_TenantLocationRefusals pins the classes of the refusals that
// keep a tenant's location a pool and slot resolved on each node, bare and
// wrapped by a service layer.
func TestClassify_TenantLocationRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"removal outside this node's pool", &seal.DataRootOutsideLocalRootsError{DataRoot: "/d"}, Internal},
		{"node is not a replica of the database", &placement.NotAReplicaError{TenantID: "t", Database: "d", NodeID: "n"}, Unavailable},
		{"placement replica names a path", &placement.ReplicaDataRootError{TenantID: "t", Database: "d", NodeID: "n", DataRoot: "/d"}, FailedPrecondition},
		{"placement entry names another database", &placement.IdentityMismatchError{TenantID: "t", Database: "d", DatabaseID: "i", GotDatabaseID: "i", GotDatabase: "e"}, FailedPrecondition},
		{"group outside the tenant's serving set", &placement.ServingSetError{TenantID: "t", Database: "d", Node: "n"}, FailedPrecondition},
		{"serving set too small for the group", &placement.ServingSetError{TenantID: "t", Database: "d", Have: 2, Need: 3}, FailedPrecondition},
		{"rebalance never moves a tenant home group", &service.RebalanceMoveError{ShardID: 7, TenantID: "t", Step: "home-group", Err: &service.HomeGroupMoveError{TenantID: "t", ShardID: 7}}, FailedPrecondition},
		{"undone tenant id not yet released", &tenant.TenantUndoPendingError{TenantID: "t", Pending: []string{"n"}}, Unavailable},
		{"deleted tenant id is retired", &tenant.TenantDeletedError{TenantID: "t"}, AlreadyExists},
		{"strict refused while the audit chain is on the system shard", &tenant.SystemAuditRouteError{TenantID: "t"}, FailedPrecondition},
		{"strict refused while the audit route cannot be read", tenant.ErrAuditRouteUnverifiable, Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for name, e := range map[string]error{"bare": tc.err, "wrapped": wrapped{tc.err}} {
				if got := Classify(e); got != tc.want {
					t.Errorf("%s: got %s, want %s", name, got, tc.want)
				}
			}
		})
	}
}

// TestClassify_IsolationPolicyChangeIsFailedPrecondition pins the class of a
// refused isolation-policy change: a loosening of the cluster floor or of a
// tenant's own policy depends on the policy in force, as a refused status
// transition does, and is not an internal fault.
func TestClassify_IsolationPolicyChangeIsFailedPrecondition(t *testing.T) {
	for name, err := range map[string]error{
		"floor loosened":  &tenant.IsolationPolicyChangeError{From: "strict", To: "operator-access"},
		"tenant loosened": &tenant.IsolationPolicyChangeError{From: "strict", To: "inherit"},
		"lost the race":   &tenant.IsolationPolicyChangeError{From: "", To: "strict"},
	} {
		t.Run(name, func(t *testing.T) {
			for shape, e := range map[string]error{"bare": err, "wrapped": wrapped{err}} {
				if got := Classify(e); got != FailedPrecondition {
					t.Errorf("%s: got %s, want %s", shape, got, FailedPrecondition)
				}
			}
		})
	}
}

// TestClassify_InvalidIsolationPolicyIsInvalidArgument pins that a policy value
// outside the enum is the caller's input error on every transport, never the
// internal fault it was answered as before it had a row.
func TestClassify_InvalidIsolationPolicyIsInvalidArgument(t *testing.T) {
	err := &tenant.InvalidIsolationPolicyError{Value: "loose"}
	for shape, e := range map[string]error{"bare": err, "wrapped": wrapped{err}} {
		if got := Classify(e); got != InvalidArgument {
			t.Errorf("%s: got %s, want %s", shape, got, InvalidArgument)
		}
	}
}

// A dead RoleBinding is a bad field in the write, whether it arrives bare or
// wrapped by a service layer.
func TestClassify_RoleBindingTenantIsInvalidArgument(t *testing.T) {
	err := &user.RoleBindingTenantError{UserID: 1, UserTenantID: "acme", BindingTenantID: "globex"}
	for name, e := range map[string]error{"bare": err, "wrapped": wrapped{err}} {
		if got := Classify(e); got != InvalidArgument {
			t.Errorf("%s: got %s, want %s", name, got, InvalidArgument)
		}
	}
}

// TestClassify_TenantAgentScopeIsInvalidArgument pins row #1877: assigning
// the tenant-agent role in the system tenant is a bad request, not a
// permission denial.
func TestClassify_TenantAgentScopeIsInvalidArgument(t *testing.T) {
	err := &role.TenantAgentScopeError{RoleID: "r1", TenantID: "system"}
	for name, e := range map[string]error{"bare": err, "wrapped": wrapped{err}} {
		if got := Classify(e); got != InvalidArgument {
			t.Errorf("%s: got %s, want %s", name, got, InvalidArgument)
		}
	}
}

// TestClassify_ResolveErrorDefinitiveCausesAreNotUnavailable is the re-review
// companion to the parity sample authRule carries for a TRANSIENT
// *rbac.ResolveError (authSamples, context.DeadlineExceeded): a DEFINITIVE
// cause must not become a retryable 503 just because it happens to be
// wrapped the same way.
//
// This cannot live in authSamples: authRule's own classifier
// (pkg/auth/middleware.ClassifyAuthError) reports these as Unknown, so
// Conditions() would record "Want: Unclassified" for them, and the generic
// chain actually classifies them further down -- identityRules' own
// RoleNotFoundError/ValidationError rows -- giving a REAL answer that
// disagrees with another row sharing the same (wrong) "Want" bucket. Tried
// first; TestEveryTransportAgreesOnEveryCondition caught it immediately. The
// direct Classify() call below is the correct proof: it exercises the exact
// same full chain every transport's ServiceErrorStatus/Code calls, without
// forcing these two samples through authRule's narrower "is this an auth
// class" lens.
func TestClassify_ResolveErrorDefinitiveCausesAreNotUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"a deleted or never-existent role", &rbac.ResolveError{Err: &role.RoleNotFoundError{ID: "deleted-role"}}, NotFound},
		{"a malformed request", &rbac.ResolveError{Err: &role.ValidationError{Field: "id", Reason: "must not be empty"}}, InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// tc.want is never Unavailable for these cases, so pinning the
			// exact class below already proves the cause did not become a
			// retryable 503 -- a second call asserting only "!= Unavailable"
			// checked nothing the line above had not already checked (BL2, N6).
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// TestClassify_CorruptMigrationClaimIsDataLoss pins that an undecodable
// migration claim is DataLoss, not the retryable Unavailable of a store
// that is not bound yet: a retry never repairs the record.
func TestClassify_CorruptMigrationClaimIsDataLoss(t *testing.T) {
	err := &credentials.OperationError{
		Op:    "migrate",
		Cause: &credentials.OperationError{Op: "decode migration claim", Cause: fmt.Errorf("%w: k", credentials.ErrCorruptMigrationClaim)},
	}
	if got := Classify(err); got != DataLoss {
		t.Fatalf("Classify = %v, want DataLoss", got)
	}
}

// TestClassify_CredentialLifecycleRefusals pins the class of each refusal a
// lifecycle mutation returns before it writes: an inactive gate is a
// precondition, not an internal fault, and stays one when wrapped.
func TestClassify_CredentialLifecycleRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want Class
	}{
		"inactive gate":         {&credentials.LifecycleInactiveError{Op: "soft delete"}, FailedPrecondition},
		"wrapped inactive gate": {fmt.Errorf("tenant acme: %w", &credentials.LifecycleInactiveError{Op: "destroy"}), FailedPrecondition},
		"strategy":              {credentials.ErrStrategyNotSupported, Unimplemented},
		"metadata":              {credentials.ErrInvalidMetadata, InvalidArgument},
		"reserved name":         {&credentials.ReservedCredentialNameError{Name: "app/key"}, PermissionDenied},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: Classify = %v, want %v", name, got, tc.want)
		}
	}
}

type selfClassedError struct{}

func (selfClassedError) Error() string     { return "self" }
func (selfClassedError) ErrorClass() Class { return Gone }

func TestClassify_HonoursClassed(t *testing.T) {
	if got := Classify(wrapped{selfClassedError{}}); got != Gone {
		t.Errorf("got %s, want gone", got)
	}
}

// TestClassify_PendingAdminCertStoreError covers go-qrdb#560 review item 8:
// firstboot.PendingAdminCertStoreError wraps a genuine backing-store
// failure (read, write or consume-in-place of the pending-admin-cert
// record) -- a server-side fault, exactly like user.StoreError,
// role.StoreError, cert.StoreError and tenant.StoreError, all Internal --
// and had no table row at all, so every transport fell through to
// Unclassified for it.
func TestClassify_PendingAdminCertStoreError(t *testing.T) {
	err := &firstboot.PendingAdminCertStoreError{Op: "write", Cause: errors.New("sample")}
	if got := Classify(err); got != Internal {
		t.Errorf("Classify(%T) = %s, want %s", err, got, Internal)
	}
}

// TestClassify_OnboardingRows pins the explicit class every onboardingRules
// row answers with -- certificate enrolment, trust-anchor management and
// tenant onboarding -- so a row that silently lost its class (or was
// reordered behind a more general one) fails here, not only in the generic
// loop tests that merely confirm each row recognises its own sample.
func TestClassify_OnboardingRows(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"invalid CSR", &cert.InvalidCSRError{Reason: "bad key"}, InvalidArgument},
		{"invalid BYOC certificate", &certenroll.InvalidCertificateError{Err: errors.New("decode")}, InvalidArgument},
		{"BYOC identity mismatch", &certenroll.IdentityMismatchError{TenantID: "acme", Username: "ada"}, InvalidArgument},
		{"empty trust-anchor bundle", &trustanchor.EmptyBundleError{}, InvalidArgument},
		{"invalid trust anchor", &trustanchor.InvalidAnchorError{Index: 0, Reason: "expired"}, InvalidArgument},
		{"invalid trust-anchor tenant", &trustanchor.InvalidTenantError{TenantID: "acme"}, InvalidArgument},
		{"BYOC does not chain to a trust anchor", &trustanchor.CertificateNotTrustedError{TenantID: "acme"}, InvalidArgument},
		{"trust anchor not found", &trustanchor.AnchorNotFoundError{TenantID: "acme", Fingerprint: "fp"}, NotFound},
		{"too many trust anchors", &trustanchor.TooManyAnchorsError{TenantID: "acme", Max: 8}, ResourceExhausted},
		{"no trust anchors registered yet", &trustanchor.NoAnchorsError{TenantID: "acme"}, FailedPrecondition},
		{"trust anchors externally managed", &trustanchor.ExternallyManagedError{}, FailedPrecondition},
		{"invalid pending-admin tenant", &tenantadmin.InvalidTenantError{TenantID: "acme"}, InvalidArgument},
		{"cert enrollment field error", &service.CertEnrollmentFieldError{Field: "csr_pem"}, InvalidArgument},
		{"cert enrollment not configured", &service.CertEnrollmentNotConfiguredError{Capability: "certificate issuance"}, Unimplemented},
		{"tenant onboarding field error", &service.TenantOnboardingFieldError{Field: "admin_username"}, InvalidArgument},
		{"tenant onboarding not configured", &service.TenantOnboardingNotConfiguredError{}, Unimplemented},
		{"missing admin credential", &bootstrap.MissingAdminCredentialError{}, InvalidArgument},
		{"conflicting admin credential", &bootstrap.ConflictingAdminCredentialError{}, InvalidArgument},
		{"invalid trust anchors at provisioning", &bootstrap.InvalidTrustAnchorsError{Cause: errors.New("bad PEM")}, InvalidArgument},
		{"incomplete tenant SO", &firstboot.IncompleteSOError{Field: "so_pin"}, InvalidArgument},
		{"conflicting SO credential", &firstboot.ConflictingSOCredentialError{}, InvalidArgument},
		{"SO matches admin", &firstboot.SOMatchesAdminError{Field: "key"}, InvalidArgument},
		{"SO partly matches admin", &bootstrap.SOPartlyMatchesAdminError{Field: "username"}, InvalidArgument},
		{"SO credential rejected classifies as its cause", &bootstrap.SOCredentialRejectedError{Cause: &cert.InvalidCSRError{}}, InvalidArgument},
		{"SO enrolment classifies as its cause", &bootstrap.TenantSOEnrollmentError{Op: "PIN commit", Cause: &bootstrap.MissingProvisioningSeamError{}}, Unimplemented},
		{"missing provisioning seam", &bootstrap.MissingProvisioningSeamError{Seam: "cert signer"}, Unimplemented},
		{"invitation invalid", &service.InvitationInvalidError{}, Unauthenticated},
		{"invitation field", &service.InvitationFieldError{Field: "token", Reason: "is required"}, InvalidArgument},
		{"invitation key in use", &service.InvitationKeyInUseError{}, AlreadyExists},
		{"invitation account active", &service.InvitationAccountActiveError{Username: "bob"}, FailedPrecondition},
		{"registration closed", service.ErrRegistrationClosed, PermissionDenied},
		{"registration denied", &service.RegistrationDeniedError{Err: errors.New("captcha")}, PermissionDenied},
		{"registration mode invalid", tenant.ErrInvalidRegistrationMode, InvalidArgument},
		{"registration open on system tenant", tenant.ErrSystemTenantRegistrationOpen, InvalidArgument},
		{"account not pending", &user.AccountNotPendingError{ID: 1, Lifecycle: string(user.LifecycleActive)}, FailedPrecondition},
		{"account not active", fmt.Errorf("record login: %w", &user.AccountNotActiveError{ID: 1, Lifecycle: user.LifecycleSuspended}), FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// TestClassify_FirstInitSamples pins the trust-on-first-init refusals as
// PermissionDenied: the caller DID present a verified certificate (the
// window is only reached after that), and that identity may not initialize
// THIS tenant's barrier -- the same reading authClassByFailure gives every
// AuthFailureUnauthorized.
func TestClassify_FirstInitSamples(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"wrong certificate for the onboarded admin", &authmw.FirstInitCertificateMismatchError{TenantID: "acme", Username: "ada", PresentedThumbprint: "ff"}},
		{"no first admin onboarded under mtls_binding_policy required", &authmw.FirstInitNotOnboardedError{TenantID: "acme"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != PermissionDenied {
				t.Errorf("got %s, want %s", got, PermissionDenied)
			}
		})
	}
}

// TestAuthClassByFailure_CoversEveryKnownClass: an auth class with no row
// would fall through to the domain rows and be classified by coincidence.
func TestAuthClassByFailure_CoversEveryKnownClass(t *testing.T) {
	for _, c := range []authmw.AuthFailureClass{
		authmw.AuthFailureUnauthenticated,
		authmw.AuthFailureUnauthorized,
		authmw.AuthFailureUnavailable,
		authmw.AuthFailureRateLimited,
		authmw.AuthFailureAuditUnavailable,
	} {
		if _, ok := authClassByFailure[c]; !ok {
			t.Errorf("auth class %s has no row", c)
		}
	}
	if _, ok := authClassByFailure[authmw.AuthFailureUnknown]; ok {
		t.Error("AuthFailureUnknown must fall through to the rest of the table")
	}
}

func TestAll_IsTheWholeEnumerationInOrder(t *testing.T) {
	all := All()
	if len(all) != int(numClasses) {
		t.Fatalf("All has %d classes, want %d", len(all), numClasses)
	}
	for i, c := range all {
		if int(c) != i {
			t.Errorf("All()[%d] = %d", i, c)
		}
	}
}

func TestClass_String(t *testing.T) {
	for _, c := range All() {
		if name, ok := classNames[c]; !ok || c.String() != name {
			t.Errorf("class %d has no name", c)
		}
	}
	if got := numClasses.String(); got != "class(20)" {
		t.Errorf("out-of-range class renders %q", got)
	}
}

// BenchmarkClassify measures the error path's cost: a condition near the top
// of the table, one near the bottom, and the worst case — an error no row
// recognises, which walks every row.
func BenchmarkClassify(b *testing.B) {
	for _, bc := range []struct {
		name string
		err  error
	}{
		{"early row", &service.KeyNotFoundError{Key: "k"}},
		{"late row", &service.ProposeError{Err: errors.New("raft")}},
		{"unclassified", errors.New("nobody typed this")},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = Classify(bc.err)
			}
		})
	}
}

// TestClassify_ClusterSeal pins how every transport answers a cluster seal
// condition, including when the tenant or database service wraps it -- a
// tenant's BarrierError must not turn a retryable unconfirmed record into an
// internal fault, or a lost race into one.
func TestClassify_ClusterSeal(t *testing.T) {
	notConfirmed := &clusterseal.RecordNotConfirmedError{Barrier: clusterseal.TenantBarrier("t"), Op: "seal", Err: errors.New("no quorum")}
	conflict := &clusterseal.SealEpochConflictError{Barrier: clusterseal.NodeBarrier()}
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"seal record not confirmed", notConfirmed, Unavailable},
		{"seal record not confirmed inside a tenant barrier error", &tenant.BarrierError{TenantID: "t", Op: "seal", Err: notConfirmed}, Unavailable},
		{"lost seal race", conflict, Aborted},
		{"lost seal race inside a tenant barrier error", &tenant.BarrierError{TenantID: "t", Op: "clear-cluster-seal", Err: conflict}, Aborted},
		{"cluster sealing not active", clusterseal.ErrInactive, FailedPrecondition},
		{"stream ended by a seal", &clusterseal.SealedError{Barrier: clusterseal.NodeBarrier()}, Unavailable},
		{"node cut off from the seal records", &clusterseal.SealStateUnconfirmedError{}, Unavailable},
		{"corrupt seal record", &clusterseal.CorruptRecordError{Barrier: clusterseal.NodeBarrier()}, Internal},
		{"malformed barrier name", &clusterseal.InvalidBarrierError{Name: "x"}, InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// TestClassify_BarrierInit pins how every transport answers a barrier init
// statement condition: a statement the owner did not sign is never a
// retryable or internal fault, and a store failure inside the package's
// wrapper is classified by its cause.
func TestClassify_BarrierInit(t *testing.T) {
	b := clusterseal.TenantBarrier("t")
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"statement signed by another key", &barrierinit.InitStatementError{Barrier: b, Epoch: 1, Reason: barrierinit.ReasonWrongSigner}, PermissionDenied},
		{"barrier already claimed", &barrierinit.BarrierAlreadyInitializedError{Barrier: b}, AlreadyExists},
		{"anchor pinned to another admin", &barrierinit.AnchorConflictError{Barrier: b}, AlreadyExists},
		{"epoch does not follow", &barrierinit.EpochConflictError{Barrier: b, Epoch: 3, Current: 1}, Aborted},
		{"corrupt init record", &barrierinit.CorruptRecordError{Key: barrierinit.Prefix + string(b)}, Internal},
		{"guarded writes not active", &barrierinit.GuardedWritesUnavailableError{}, Unavailable},
		{"raft tenant init without a statement", &tenant.InitStatementRequiredError{TenantID: "t"}, InvalidArgument},
		{"signed init reference replayed", &tenant.SignedInitError{TenantID: "t", Reason: tenant.SignedInitUnknown}, PermissionDenied},
		{"signed init reference expired", &tenant.SignedInitError{TenantID: "t", Reason: tenant.SignedInitExpired}, PermissionDenied},
		{"signed init without a signature", &tenant.SignedInitFieldRequiredError{Field: "signature"}, InvalidArgument},
		{"too many signed inits", &tenant.TooManySignedInitsError{Limit: 1}, ResourceExhausted},
		{"signed init on a node without a book", &tenant.SignedInitUnsupportedError{TenantID: "t"}, FailedPrecondition},
		{"raft tenant unseal without a statement", &tenant.InitStatementMissingError{TenantID: "t"}, FailedPrecondition},
		{"platform statement for an owner's barrier", &tenant.BarrierError{TenantID: "t", Op: "unseal", Err: tenant.ErrNotPlatformCustody}, FailedPrecondition},
		{"unseal strategy is not the sealed one", &tenant.BarrierError{TenantID: "t", Op: "unseal", Err: &seal.UnsealStrategyMismatchError{Sealed: seal.StrategyPassphrase, Requested: seal.StrategyNone}}, FailedPrecondition},
		{"stored statement no longer verifies", &tenant.BarrierError{TenantID: "t", Op: "init statement", Err: &barrierinit.InitStatementError{Barrier: b, Epoch: 1, Reason: barrierinit.ReasonWrongSigner}}, PermissionDenied},
		{"per-node barrier keys not active", &feature.NotActiveError{Feature: featuregate.PerNodeBarrierKeys}, Unavailable},
		{"key provider refused the init", &tenant.BarrierError{TenantID: "t", Op: "strategy", Err: &seal.BarrierKeyRefusedError{Barrier: string(b)}}, PermissionDenied},
		{"key provider refused the unseal", &tenant.BarrierError{TenantID: "t", Op: "strategy", Err: &seal.BarrierKeyRefusedError{Barrier: string(b), Reason: "pcr 7"}}, PermissionDenied},
		{"key provider unavailable", &tenant.BarrierError{TenantID: "t", Op: "strategy", Err: &seal.BarrierKeyUnavailableError{Barrier: string(b)}}, Unavailable},
		{"key provider unavailable with a cause", &tenant.BarrierError{TenantID: "t", Op: "strategy", Err: &seal.BarrierKeyUnavailableError{Barrier: string(b), Err: context.DeadlineExceeded}}, Unavailable},
		{"key provider outage wrapping a refusal", &tenant.BarrierError{TenantID: "t", Op: "strategy", Err: &seal.BarrierKeyUnavailableError{Barrier: string(b), Err: &seal.BarrierKeyRefusedError{Barrier: string(b)}}}, Unavailable},
		{"store failure is its cause", &barrierinit.StoreError{Op: "claim init record", Err: context.DeadlineExceeded}, Classify(context.DeadlineExceeded)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// TestClassify_WriteGuardRefusals pins how every transport answers a write
// whose condition was refused: by the state machine, or before the write
// because the condition could not be enforced.
func TestClassify_WriteGuardRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"condition did not hold", &service.WriteGuardRefusedError{Key: "k"}, Aborted},
		{"guarded writes not active", &featuregate.NotActivatedError{
			Missing: []feature.Feature{featuregate.GuardedWrites},
			Cause:   &feature.NotActiveError{Feature: featuregate.GuardedWrites, ShardID: 1},
		}, Unavailable},
		{"store or write mode cannot enforce it", &service.CapabilityUnsupportedError{Message: "x"}, Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}
