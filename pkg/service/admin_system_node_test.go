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

package service_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	systemNodeTrustDomain = "test.cluster"
	systemNodeReplica     = 4
	systemNodeAddr        = "four.example:1"
	systemNodeURI         = "spiffe://test.cluster/node/four.example:1"
	systemNodeCustomer    = "acme"
)

// systemNodeHost leads a system shard with the members of its membership,
// which has none by default.
type systemNodeHost struct {
	service.AdminHost
	membership    quicraft.Membership
	membershipErr error
	// info is what NodeHostInfo reports, and add what an add answers.
	info *quicraft.NodeHostInfo
	add  func() (*quicraft.RequestState, error)
}

func (h *systemNodeHost) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	return &h.membership, h.membershipErr
}

func (h *systemNodeHost) LeaderID(uint64) (uint64, bool, error) { return 1, true, nil }

func (h *systemNodeHost) NodeHostInfo(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	return h.info
}

func (h *systemNodeHost) NodeIdentity() string { return "" }

func (h *systemNodeHost) RequestAddNodeWithIdentity(context.Context, uint64, uint64, string, string, uint64, ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	return h.add()
}

// systemNodeTrail keeps the events it is given, or refuses them.
type systemNodeTrail struct {
	audit.AuditLogger
	events []audit.AuditEvent
	err    error
}

func (l *systemNodeTrail) Emit(_ context.Context, ev audit.AuditEvent) error {
	if l.err != nil {
		return l.err
	}
	l.events = append(l.events, ev)
	return nil
}

// systemNodeFixture is an admin service with a join ledger that has admitted
// one node, over the real authorizer and the built-in roles.
type systemNodeFixture struct {
	admin *service.AdminService
	host  *systemNodeHost
	store kvstore.AtomicKVStore
	trail *systemNodeTrail
	roles role.RoleServicer
}

func newSystemNodeFixture(t *testing.T) *systemNodeFixture {
	t.Helper()
	f := &systemNodeFixture{
		host:  &systemNodeHost{},
		store: kvstore.NewMemoryKVStore(),
		trail: &systemNodeTrail{},
		roles: authtest.BuiltInRoles(t, tenantid.System, systemNodeCustomer),
	}
	f.bind(t, f.host)
	return f
}

// bind makes f.admin an admin service on host, over f's store and trail.
func (f *systemNodeFixture) bind(t *testing.T, host service.AdminHost) {
	t.Helper()
	f.admin = service.NewAdminService(host, service.WithClusterJoinTokenStore(f.store, systemNodeTrustDomain)).(*service.AdminService)
	ledger := clusterenroll.NewMemberLedger(f.store, systemNodeTrustDomain)
	if err := ledger.RecordAdded(context.Background(), systemNodeReplica, systemNodeAddr, "spki:"+strings.Repeat("44", 32), nil); err != nil {
		t.Fatalf("RecordAdded: %v", err)
	}
	service.BindMemberLedger(f.admin, ledger)
	service.BindSystemNodeControls(f.admin, authmw.New(rbac.New(f.roles), authmw.WithRoleResolver(f.roles)), f.trail, audit.FailClosed)
}

// as is a request of a principal of tenantID that holds exactly perms.
func (f *systemNodeFixture) as(t *testing.T, tenantID string, perms ...permission.Permission) context.Context {
	t.Helper()
	id := authtest.Grant(t, f.roles, &auth.Identity{Subject: "operator@" + tenantID, TenantID: tenantID}, perms...)
	return auth.WithIdentity(context.Background(), id)
}

// marks reports whether the store has a record that says system_node.
func (f *systemNodeFixture) marks(t *testing.T) bool {
	t.Helper()
	keys, err := f.store.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, key := range keys {
		value, err := f.store.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
		if strings.Contains(string(value), `"system_node":true`) {
			return true
		}
	}
	return false
}

// pending queues a signing request and returns its ID.
func (f *systemNodeFixture) pending(t *testing.T) string {
	t.Helper()
	rec, err := clusterenroll.SubmitPendingJoinRequest(context.Background(), f.store, &clusterenroll.JoinRequest{CSRDER: []byte("csr")}, 0)
	if err != nil {
		t.Fatalf("SubmitPendingJoinRequest: %v", err)
	}
	return rec.ID
}

// acts are the acts that say a node is the system tenant's.
func (f *systemNodeFixture) acts(t *testing.T) map[string]func(context.Context) error {
	id := f.pending(t)
	return map[string]func(context.Context) error{
		"verb": func(ctx context.Context) error { return f.admin.SetSystemNode(ctx, systemNodeReplica, true) },
		"token": func(ctx context.Context) error {
			_, _, err := f.admin.MintJoinToken(ctx, "five.example:1", time.Hour, true)
			return err
		},
		"approval": func(ctx context.Context) error { return f.admin.ApproveJoinRequest(ctx, id, "six.example:1", true) },
	}
}

func TestSetSystemNode_NeedsItsPermission(t *testing.T) {
	for _, name := range []string{"verb", "token", "approval"} {
		t.Run(name, func(t *testing.T) {
			f := newSystemNodeFixture(t)
			act := f.acts(t)[name]

			// Every other permission an admission takes is not enough.
			var denied *rbac.PermissionDeniedError
			err := act(f.as(t, tenantid.System, permission.AdminAddMember, permission.ClusterJoinToken, permission.ClusterJoinIdentityRetire))
			if !errors.As(err, &denied) {
				t.Fatalf("without %s = %v, want *rbac.PermissionDeniedError", permission.AdminSystemNode, err)
			}
			if err := act(context.Background()); !errors.Is(err, auth.ErrUnauthenticated) {
				t.Fatalf("without an identity = %v, want auth.ErrUnauthenticated", err)
			}
			if f.marks(t) {
				t.Fatal("a refused act recorded the mark")
			}
			f = newSystemNodeFixture(t)
			act = f.acts(t)[name]
			if err := act(f.as(t, tenantid.System, permission.AdminSystemNode)); err != nil {
				t.Fatalf("with %s = %v", permission.AdminSystemNode, err)
			}
			if !f.marks(t) {
				t.Fatal("the permitted act recorded no mark")
			}
		})
	}

	t.Run("an admission without the mark needs none", func(t *testing.T) {
		f := newSystemNodeFixture(t)
		ctx := f.as(t, tenantid.System, permission.ClusterJoinToken)
		if _, _, err := f.admin.MintJoinToken(ctx, "five.example:1", time.Hour, false); err != nil {
			t.Fatalf("MintJoinToken: %v", err)
		}
		if err := f.admin.ApproveJoinRequest(ctx, f.pending(t), "six.example:1", false); err != nil {
			t.Fatalf("ApproveJoinRequest: %v", err)
		}
		if f.marks(t) || len(f.trail.events) != 0 {
			t.Fatalf("mark %v, audit %+v; want neither", f.marks(t), f.trail.events)
		}
	})

	t.Run("nothing bound that decides", func(t *testing.T) {
		admin := service.NewAdminService(&systemNodeHost{}).(*service.AdminService)
		if err := admin.SetSystemNode(context.Background(), systemNodeReplica, true); err == nil ||
			!strings.Contains(err.Error(), string(permission.AdminSystemNode)) {
			t.Fatalf("SetSystemNode with no authorizer = %v, want a refusal that names the permission", err)
		}
	})
}

// systemNodePeers attests every peer that has a certificate.
type systemNodePeers struct{}

func (systemNodePeers) VerifyPeer(_ context.Context, p auth.AttestedPeer) (*auth.PeerAttestation, error) {
	return &auth.PeerAttestation{PeerThumbprint: p.Thumbprint, CollectedAt: time.Now(), Passed: true}, nil
}

// A token and an approval that set the mark take the attested peer that
// admin:system_node asks for, although cluster:join_token asks for none.
func TestSystemNode_TokenAndApprovalTakeAnAttestedPeer(t *testing.T) {
	gate, err := authmw.NewPeerAttestationGate(systemNodePeers{}, authmw.PeerAttestationPolicy{
		Permissions: []permission.Permission{permission.AdminSystemNode}, MaxEvidenceAge: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewPeerAttestationGate: %v", err)
	}
	for _, name := range []string{"token", "approval"} {
		t.Run(name, func(t *testing.T) {
			f := newSystemNodeFixture(t)
			service.BindSystemNodeControls(f.admin, authmw.New(rbac.New(f.roles),
				authmw.WithRoleResolver(f.roles), authmw.WithPeerAttestationGate(gate)), f.trail, audit.FailClosed)
			act := f.acts(t)[name]
			ctx := f.as(t, tenantid.System, permission.ClusterJoinToken, permission.AdminSystemNode)

			var refused *authmw.PeerAttestationRefusedError
			if err := act(ctx); !errors.As(err, &refused) || refused.Permission != permission.AdminSystemNode || f.marks(t) {
				t.Fatalf("without a peer = %v, marked %v; want *middleware.PeerAttestationRefusedError and no mark", err, f.marks(t))
			}
			if _, _, err := f.admin.MintJoinToken(ctx, "seven.example:1", time.Hour, false); err != nil {
				t.Fatalf("MintJoinToken without the mark = %v", err)
			}
			attested := auth.WithTLSState(ctx, &tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{{RawSubjectPublicKeyInfo: []byte("operator")}},
			})
			if err := act(attested); err != nil || !f.marks(t) {
				t.Fatalf("by an attested peer = %v, marked %v; want the mark", err, f.marks(t))
			}
		})
	}
}

func TestSetSystemNode_CustomerTenantsAdminRefused(t *testing.T) {
	f := newSystemNodeFixture(t)
	admin := &auth.Identity{
		Subject: "admin@" + systemNodeCustomer, TenantID: systemNodeCustomer,
		Roles: []string{role.SystemRoleID(systemNodeCustomer, role.RoleNameAdmin)},
	}
	for principal, ctx := range map[string]context.Context{
		"built-in admin": auth.WithIdentity(context.Background(), admin),
		"granted role":   f.as(t, systemNodeCustomer, permission.AdminSystemNode, permission.ClusterJoinToken),
	} {
		for name, act := range f.acts(t) {
			t.Run(principal+"/"+name, func(t *testing.T) {
				var denied *rbac.PermissionDeniedError
				if err := act(ctx); !errors.As(err, &denied) {
					t.Fatalf("err = %v, want *rbac.PermissionDeniedError", err)
				}
				if f.marks(t) {
					t.Fatal("a refused act recorded the mark")
				}
			})
		}
	}
}

func TestSetSystemNode_IsAudited(t *testing.T) {
	for _, tc := range []struct{ name, action, node string }{
		{"verb", "cluster.system_node.set", systemNodeURI},
		{"token", "cluster.system_node.join_token", "five.example:1"},
		{"approval", "cluster.system_node.join_approval", "six.example:1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSystemNodeFixture(t)
			act := f.acts(t)[tc.name]
			ctx := f.as(t, tenantid.System, permission.AdminSystemNode)
			if err := act(ctx); err != nil {
				t.Fatalf("act: %v", err)
			}
			var outcomes []string
			for _, ev := range f.trail.events {
				outcomes = append(outcomes, ev.Outcome)
				if ev.Action != tc.action || ev.Actor != "operator@"+tenantid.System || ev.Attributes["system_node"] != true {
					t.Fatalf("event = %+v, want %s by the principal with the value", ev, tc.action)
				}
			}
			if want := []string{audit.OutcomePermitted, audit.OutcomeSuccess}; !slices.Equal(outcomes, want) {
				t.Fatalf("outcomes = %v, want %v", outcomes, want)
			}
			if got := f.trail.events[1].Attributes["node"]; got != tc.node {
				t.Fatalf("node = %v, want %s", got, tc.node)
			}
		})
		t.Run(tc.name+" that cannot be recorded in the trail", func(t *testing.T) {
			f := newSystemNodeFixture(t)
			act := f.acts(t)[tc.name]
			f.trail.err = errors.New("disk full")
			if err := act(f.as(t, tenantid.System, permission.AdminSystemNode)); !errors.Is(err, f.trail.err) {
				t.Fatalf("err = %v, want the trail's own", err)
			}
			if f.marks(t) {
				t.Fatal("an act the trail refused recorded the mark")
			}
		})
	}

	t.Run("withdrawal", func(t *testing.T) {
		f := newSystemNodeFixture(t)
		ctx := f.as(t, tenantid.System, permission.AdminSystemNode)
		for _, value := range []bool{true, false} {
			if err := f.admin.SetSystemNode(ctx, systemNodeReplica, value); err != nil {
				t.Fatalf("SetSystemNode(%v): %v", value, err)
			}
			last := f.trail.events[len(f.trail.events)-1]
			if last.Attributes["system_node"] != value || last.Attributes["replica_id"] != uint64(systemNodeReplica) || f.marks(t) != value {
				t.Fatalf("event %+v, marked %v; want the value %v", last, f.marks(t), value)
			}
		}
	})
}

func TestSetSystemNode_WithdrawalFromAMemberRefused(t *testing.T) {
	member := map[uint64]string{systemNodeReplica: systemNodeAddr}
	marked := func(t *testing.T) (*systemNodeFixture, context.Context) {
		t.Helper()
		f := newSystemNodeFixture(t)
		ctx := f.as(t, tenantid.System, permission.AdminSystemNode)
		if err := f.admin.SetSystemNode(ctx, systemNodeReplica, true); err != nil {
			t.Fatalf("SetSystemNode(true): %v", err)
		}
		return f, ctx
	}
	requireKept := func(t *testing.T, f *systemNodeFixture, err error) {
		t.Helper()
		var refusal *service.SystemNodeMemberError
		if !errors.As(err, &refusal) || refusal.ReplicaID != systemNodeReplica {
			t.Fatalf("withdrawal = %v, want *service.SystemNodeMemberError", err)
		}
		if !strings.Contains(err.Error(), "member remove") {
			t.Fatalf("the refusal %q does not name member remove", err)
		}
		if !f.marks(t) {
			t.Fatal("a refused withdrawal took the mark")
		}
	}

	for name, membership := range map[string]quicraft.Membership{
		"voter":    {Nodes: member},
		"observer": {Observers: member},
		"witness":  {Witnesses: member},
	} {
		t.Run(name, func(t *testing.T) {
			f, ctx := marked(t)
			f.host.membership = membership
			requireKept(t, f, f.admin.SetSystemNode(ctx, systemNodeReplica, false))
			if err := f.admin.SetSystemNode(ctx, systemNodeReplica, true); err != nil {
				t.Fatalf("recording a member again = %v", err)
			}
		})
	}

	t.Run("add under way", func(t *testing.T) {
		f, ctx := marked(t)
		var during error
		stopped := errors.New("proposal stopped")
		f.host.add = func() (*quicraft.RequestState, error) {
			// The ledger has vouched for the node, and its vote is not in
			// the membership yet.
			during = f.admin.SetSystemNode(ctx, systemNodeReplica, false)
			return nil, stopped
		}
		err := f.admin.AddMember(ctx, shard.ShardKV, systemNodeReplica, systemNodeAddr, "spki:"+strings.Repeat("44", 32))
		if !errors.Is(err, stopped) {
			t.Fatalf("AddMember = %v, want it to reach the proposal", err)
		}
		requireKept(t, f, during)
		if err := f.admin.SetSystemNode(ctx, systemNodeReplica, false); err != nil || f.marks(t) {
			t.Fatalf("withdrawal after the failed add = %v, marked %v; want it withdrawn", err, f.marks(t))
		}
	})

	t.Run("follower", func(t *testing.T) {
		f, ctx := marked(t)
		f.host.info = &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{{
			ShardID: shard.ShardKV, ReplicaID: 2, Nodes: map[uint64]string{1: "one.example:1", 2: "two.example:1"},
		}}}
		var elsewhere *service.NotLeaderError
		if err := f.admin.SetSystemNode(ctx, systemNodeReplica, false); !errors.As(err, &elsewhere) || elsewhere.LeaderID != 1 {
			t.Fatalf("withdrawal on a follower = %v, want *service.NotLeaderError naming replica 1", err)
		}
		if !f.marks(t) {
			t.Fatal("a follower withdrew the mark")
		}
	})
}

// systemNodeGatedHost is a raft host whose cluster has activated the features
// in active.
type systemNodeGatedHost struct {
	*systemNodeHost
	active []feature.Feature
}

func (h *systemNodeGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return slices.Contains(h.active, f)
}

// Nothing is marked while a member may not know the mark: every act that sets
// it is refused and records nothing, and an admission without it is not.
func TestSetSystemNode_RefusedUntilEveryMemberKnowsTheMark(t *testing.T) {
	for _, name := range []string{"verb", "token", "approval"} {
		t.Run(name, func(t *testing.T) {
			f := newSystemNodeFixture(t)
			host := &systemNodeGatedHost{systemNodeHost: f.host, active: []feature.Feature{featuregate.GuardedWrites}}
			f.bind(t, host)
			act := f.acts(t)[name]
			ctx := f.as(t, tenantid.System, permission.AdminSystemNode)

			var inactive *feature.NotActiveError
			if err := act(ctx); !errors.As(err, &inactive) || inactive.Feature != featuregate.SystemNodeRecord {
				t.Fatalf("before the activation = %v, want *feature.NotActiveError for %s", err, featuregate.SystemNodeRecord)
			}
			if f.marks(t) || len(f.trail.events) != 0 {
				t.Fatalf("mark %v, audit %+v; want neither", f.marks(t), f.trail.events)
			}
			if err := f.admin.SetSystemNode(ctx, systemNodeReplica, false); err != nil {
				t.Fatalf("SetSystemNode(false) before the activation = %v", err)
			}
			if _, _, err := f.admin.MintJoinToken(ctx, "seven.example:1", time.Hour, false); err != nil {
				t.Fatalf("MintJoinToken without the mark before the activation = %v", err)
			}

			host.active = append(host.active, featuregate.SystemNodeRecord)
			if err := act(ctx); err != nil || !f.marks(t) {
				t.Fatalf("after the activation = %v, marked %v; want the mark", err, f.marks(t))
			}
		})
	}
}

// lostReplyStore fails the conditional writes made while fail is set. A failed
// write is stored first when commits is set, and its request is over then.
type lostReplyStore struct {
	kvstore.AtomicKVStore
	fail    error
	commits bool
	unread  bool
	over    context.CancelFunc
}

func (s *lostReplyStore) lose(write func() (bool, error)) (bool, error) {
	if s.fail == nil {
		return write()
	}
	if s.commits {
		if stored, err := write(); err != nil || !stored {
			return stored, err
		}
	}
	s.over()
	return false, s.fail
}

func (s *lostReplyStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.lose(func() (bool, error) { return s.AtomicKVStore.PutIfAbsent(ctx, key, value) })
}

func (s *lostReplyStore) CompareAndSwap(ctx context.Context, key string, old, next []byte) (bool, error) {
	return s.lose(func() (bool, error) { return s.AtomicKVStore.CompareAndSwap(ctx, key, old, next) })
}

func (s *lostReplyStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, bounded := ctx.Deadline(); bounded && s.unread {
		return nil, errors.New("no leader")
	}
	return s.AtomicKVStore.Get(ctx, key)
}

// The trail says of a write that failed what is known of it: that the node was
// recorded when the record is there, that it was not when the error proves it,
// and otherwise that nobody knows.
func TestSetSystemNode_AuditSaysWhatIsKnownOfALostWrite(t *testing.T) {
	lost := errors.New("proposal timed out")
	for name, tc := range map[string]struct {
		store   lostReplyStore
		outcome string
	}{
		"stored, reply lost": {lostReplyStore{fail: lost, commits: true}, audit.OutcomeSuccess},
		"stored, unreadable": {lostReplyStore{fail: lost, commits: true, unread: true}, audit.OutcomeFailure + ":outcome-unknown"},
		"not there yet":      {lostReplyStore{fail: lost}, audit.OutcomeFailure + ":outcome-unknown"},
		"proven not written": {lostReplyStore{fail: &kvstore.NotAppliedError{Err: lost}}, audit.OutcomeFailure + ":not-recorded"},
	} {
		for _, act := range []string{"verb", "token", "approval"} {
			t.Run(name+"/"+act, func(t *testing.T) {
				f := newSystemNodeFixture(t)
				store := &lostReplyStore{AtomicKVStore: f.store, unread: tc.store.unread}
				f.store = store
				f.bind(t, f.host)
				do := f.acts(t)[act]
				ctx, cancel := context.WithCancel(f.as(t, tenantid.System, permission.AdminSystemNode))
				defer cancel()
				store.fail, store.commits, store.over = tc.store.fail, tc.store.commits, cancel

				err := do(ctx)
				if success := tc.outcome == audit.OutcomeSuccess; success != (err == nil) || !success && !errors.Is(err, lost) {
					t.Fatalf("err = %v with the outcome %q", err, tc.outcome)
				}
				if got := f.trail.events[len(f.trail.events)-1].Outcome; got != tc.outcome {
					t.Fatalf("outcome = %q, want %q", got, tc.outcome)
				}
			})
		}
	}
}

// A verb that records nothing says why, and its audit record says it failed.
func TestSetSystemNode_FailureIsReported(t *testing.T) {
	unread := errors.New("no leader")
	for name, tc := range map[string]struct {
		prepare func(*systemNodeFixture)
		replica uint64
		want    func(error) bool
	}{
		"no admission with that number": {func(*systemNodeFixture) {}, 9, func(err error) bool {
			var unknown *service.UnknownReplicaError
			return errors.As(err, &unknown) && unknown.ReplicaID == 9
		}},
		"membership unreadable": {func(f *systemNodeFixture) { f.host.membershipErr = unread }, systemNodeReplica, func(err error) bool {
			var membership *service.MembershipError
			return errors.As(err, &membership) && errors.Is(err, unread)
		}},
		"no join ledger": {func(f *systemNodeFixture) { service.BindMemberLedger(f.admin, nil) }, systemNodeReplica, func(err error) bool {
			var unconfigured *service.ClusterJoinTokenNotConfiguredError
			return errors.As(err, &unconfigured)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSystemNodeFixture(t)
			tc.prepare(f)
			err := f.admin.SetSystemNode(f.as(t, tenantid.System, permission.AdminSystemNode), tc.replica, true)
			if !tc.want(err) {
				t.Fatalf("SetSystemNode = %v", err)
			}
			last := f.trail.events[len(f.trail.events)-1]
			if !strings.HasPrefix(last.Outcome, audit.OutcomeFailure) || f.marks(t) {
				t.Fatalf("outcome %q, marked %v; want a failure and no mark", last.Outcome, f.marks(t))
			}
		})
	}
}
