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

package quic

import (
	"crypto/tls"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

// startMethodRuleServer starts a mutual-TLS server serving modules, with a
// one-call rate-limit rule on the module method named rule, and returns a
// dial env for a client with a certificate and one without.
func startMethodRuleServer(t *testing.T, rule string, modules ...apimodule.ServiceModule) (withCert, withoutCert *integrationEnv) {
	t.Helper()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(rule, ratelimit.Policy{RatePerSecond: 1.0 / 3600, Burst: 1})
	bundle := generateMutualTLS(t)
	serverCfg := bundle.serverCfg.Clone()
	serverCfg.ClientAuth = tls.VerifyClientCertIfGiven
	bundle.serverCfg = serverCfg
	mw := authmw.New(
		&noopAuthorizer{},
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(auth.NewMTLSAuthenticator()),
		authmw.WithMTLSBindingPolicy(auth.MTLSBindingEnrolled),
		authmw.WithRateLimiter(limiter),
		authmw.WithRateLimitPolicies(policies),
	)
	withCert = startMutualTLSServer(t, &mockKVService{}, &mockAdminService{}, bundle,
		WithAuthMiddleware(mw), WithServiceModules(modules))
	certless := bundle.clientCfg.Clone()
	certless.Certificates = nil
	return withCert, &integrationEnv{srv: withCert.srv, clientCfg: certless}
}

// TestModuleMethodRule_ResourceExhausted: over a real QUIC listener, a
// one-call rule naming a module method admits the first call and answers the
// second StatusResourceExhausted without running the handler, for a unary
// method, a server-streaming one, and a public one, which is throttled by its
// source address across connections, while another address is still served.
func TestModuleMethodRule_ResourceExhausted(t *testing.T) {
	t.Run("unary", func(t *testing.T) {
		module := moduletest.New()
		env, _ := startMethodRuleServer(t, moduletest.GetMethod, module)
		conn := env.dialServer(t)
		get := mustMarshal(t, moduletest.NewRequest("w1"))
		if _, status, _ := roundTrip(t, conn, moduletest.GetMethod, 1, get); status != wire.StatusOK {
			t.Fatalf("first call: status %s, want OK", wire.StatusName(status))
		}
		if _, status, _ := roundTrip(t, conn, moduletest.GetMethod, 2, get); status != wire.StatusResourceExhausted {
			t.Fatalf("second call: status %s, want resource exhausted", wire.StatusName(status))
		}
		if runs := module.Calls(moduletest.GetMethod); runs != 1 {
			t.Fatalf("the module's handler ran %d times, want once", runs)
		}
		if _, status, _ := roundTrip(t, conn, moduletest.PutMethod, 3, get); status != wire.StatusOK {
			t.Fatalf("a method the rule does not name: status %s, want OK", wire.StatusName(status))
		}
	})

	t.Run("server stream", func(t *testing.T) {
		module := moduletest.New()
		env, _ := startMethodRuleServer(t, moduletest.ListMethod, module)
		conn := env.dialServer(t)
		list := mustMarshal(t, moduletest.NewRequest("w1"))
		// One admission for the whole stream: its messages draw nothing.
		if frames := readStream(t, conn, moduletest.ListMethod, 1, list); len(frames) != moduletest.ListLen {
			t.Fatalf("first stream: %d frames (first status %s), want %d", len(frames), firstStatus(frames), moduletest.ListLen)
		}
		frames := readStream(t, conn, moduletest.ListMethod, 2, list)
		if len(frames) != 1 || frames[0].status != wire.StatusResourceExhausted {
			t.Fatalf("second stream: %d frames (first status %s), want one resource exhausted frame", len(frames), firstStatus(frames))
		}
		if runs := module.Calls(moduletest.ListMethod); runs != 1 {
			t.Fatalf("the module's handler ran %d times, want once", runs)
		}
	})

	t.Run("public by source", func(t *testing.T) {
		var versionCalled, putCalled atomic.Bool
		_, env := startMethodRuleServer(t, widgetVersionMethod, widgetModule(&versionCalled, &putCalled)...)
		empty := mustMarshal(t, &emptypb.Empty{})
		if _, status, _ := roundTrip(t, env.dialServer(t), widgetVersionMethod, 1, empty); status != wire.StatusOK {
			t.Fatalf("first call: status %s, want OK", wire.StatusName(status))
		}
		versionCalled.Store(false)
		// A new connection has a new port and the same address.
		if _, status, _ := roundTrip(t, env.dialServer(t), widgetVersionMethod, 2, empty); status != wire.StatusResourceExhausted {
			t.Fatalf("second call on a new connection: status %s, want resource exhausted", wire.StatusName(status))
		}
		if versionCalled.Load() {
			t.Fatal("a throttled public call reached the module's handler")
		}
		// Another source address has a bucket of its own.
		if _, status, _ := roundTrip(t, dialServerFromHost(t, env, "127.0.0.2"), widgetVersionMethod, 3, empty); status != wire.StatusOK || !versionCalled.Load() {
			t.Fatalf("call from a second address: status %s, handler ran %v; want OK and the handler reached", wire.StatusName(status), versionCalled.Load())
		}
	})
}

// expectedMethods is the authoritative list of every method name that
// buildHandlers must register. Each entry corresponds to exactly one
// handler registration in dispatch.go.
var expectedMethods = []string{
	// KV (8)
	"kv.Put",
	"kv.Get",
	"kv.Delete",
	"kv.List",
	"kv.Scan",
	// The guarded write verbs (go-qrdb#124).
	"kv.PutIfAbsent",
	"kv.CompareAndDelete",
	"kv.CompareAndSwap",

	// Admin (15)
	"admin.Health",
	"admin.Status",
	"admin.Peers",
	"admin.AddMember",
	"admin.RemoveMember",
	"admin.PromoteMember",
	"admin.TransferLeadership",
	"admin.RequestSnapshot",
	"admin.Drain",
	"admin.Capabilities",
	"admin.StartShard",
	"admin.StopShard",
	"admin.GetShardState",
	"admin.GetTopology",
	"admin.GetReplicaStates",
	"admin.GetNodeCompaction",
	"admin.SetNodeCompaction",
	"admin.GetStateHashes",
	"admin.WithdrawFeature",
	"admin.MintJoinToken",
	"admin.AddObserverMember",
	"admin.ListPendingJoinRequests",
	"admin.ApproveJoinRequest",
	"admin.RejectJoinRequest",
	"admin.RetireJoinIdentity",

	// MVCC (7)
	"mvcc.PutWithLease",
	"mvcc.GetRevision",
	"mvcc.GetAtRevision",
	"mvcc.Range",
	"mvcc.Compact",
	"mvcc.CurrentRevision",
	"mvcc.RestoreToRevision",
	"mvcc.MovePrefix",

	// Transaction (1)
	"tx.Transaction",

	// Batch (6)
	"batch.Batch",
	"batch.ImportBegin",
	"batch.ImportAppend",
	"batch.ImportCommit",
	"batch.ImportAbort",

	// Watch is server-streaming (handleWatchStream); not in the unary table.

	// Lease (5)
	"lease.Grant",
	"lease.Revoke",
	"lease.KeepAlive",
	"lease.TimeToLive",
	"lease.List",

	// Lock (6)
	"lock.Acquire",
	"lock.TryLock",
	"lock.Release",
	"lock.Extend",
	"lock.Status",
	"lock.List",

	// Index (5)
	"index.Create",
	"index.Drop",
	"index.Query",
	"index.Scan",
	"index.List",

	// TimeSeries (10)
	"ts.Write",
	"ts.WriteBatch",
	"ts.Query",
	"ts.Aggregate",
	"ts.WritePoint",
	"ts.RichQuery",
	"ts.DeleteSeries",
	"ts.GetRetention",
	"ts.SetRetention",
	"ts.ListMetrics",

	// Vector (20)
	"vector.CreateNamespace",
	"vector.UpdateNamespace",
	"vector.DeleteNamespace",
	"vector.ListNamespaces",
	"vector.GetNamespaceInfo",
	"vector.Upsert",
	"vector.Get",
	"vector.Delete",
	"vector.BatchUpsert",
	"vector.BatchDelete",
	"vector.List",
	"vector.UpdateMetadata",
	"vector.SearchSimilar",
	"vector.SearchByMetadata",
	"vector.HybridSearch",
	"vector.SearchByID",
	"vector.RebuildIndex",
	"vector.GetRebuildProgress",
	"vector.GetIndexStats",
	"vector.CompactNamespace",
	"vector.GetCompactionProgress",

	// User management (10)
	"user.Create",
	"user.Get",
	"user.GetByUsername",
	"user.GetByEmail",
	"user.GetByCertThumbprint",
	"user.AddCertBinding",
	"user.ActivateWithCertBinding",
	"user.RemoveCertBinding",
	"user.Update",
	"user.Delete",
	"user.List",
	"user.Enable",
	"user.ActivatePending",
	"user.Disable",
	"user.Suspend",
	"user.Unsuspend",
	"user.Register",

	// IAM group management (9)
	"group.Create",
	"group.Get",
	"group.GetByName",
	"group.Update",
	"group.Delete",
	"group.List",
	"group.AddMember",
	"group.RemoveMember",
	"group.ListMembers",

	// Role management (10)
	"role.Create",
	"role.Get",
	"role.GetByName",
	"role.Update",
	"role.Delete",
	"role.List",
	"role.Assign",
	"role.Unassign",
	"role.ListPermissions",
	"role.ListPermissionCatalog",
	"role.ResolvePermissions",
	"role.ListOwnPermissions",
	"role.Authorize",
	"role.ReconcileBuiltIn",
	"role.ReconcileBuiltInAllTenants",

	// Certificate management (4)
	"cert.Issue",
	"cert.Enroll",
	"cert.Delegate",
	"cert.DelegationPolicyPut",
	"cert.DelegationPolicyList",
	"cert.DelegationPolicyDelete",
	"cert.Revoke",
	"cert.List",

	// Collection (9)
	"collection.Create",
	"collection.Drop",
	"collection.List",
	"collection.GetInfo",
	"collection.InsertDocument",
	"collection.GetDocument",
	"collection.UpdateDocument",
	"collection.DeleteDocument",
	"collection.ListDocuments",

	// Database management (9)
	"db.Create",
	"db.Get",
	"db.List",
	"db.Drop",
	"db.UpdateProtocol",
	"db.UpdateEtcd",
	"db.UpdateRaft",
	"db.Scale",
	"db.UpdateBarrier",
	"db.UpdateConnection",
	"db.UpdateSQL",
	"db.UpdateCompaction",
	"db.Seal",
	"db.Unseal",
	"db.BarrierStatus",
	"db.BarrierOfficerRegister",
	"db.BarrierOfficerList",
	"db.BarrierShamirInitialize",
	"db.BarrierShareClaimBegin",
	"db.BarrierShareClaimComplete",
	"db.BarrierQuorumBegin",
	"db.BarrierQuorumSubmit",
	"db.BarrierRekeyStart",
	"db.BarrierOfficerRevoke",
	"db.BarrierOfficerUnenrol",

	// SQL (1)
	"sql.Query",

	// Barrier (24)
	"barrier.Initialize",
	"barrier.ClusterUnseal",
	"barrier.Unseal",
	"barrier.ChangePassphrase",
	"barrier.Seal",
	"barrier.Status",
	"barrier.ShamirInitialize",
	"barrier.EnableEncryption",
	"barrier.RecoveryGenerate",
	"barrier.RecoveryDelete",
	"barrier.RecoveryStatus",
	"barrier.OfficerRegister",
	"barrier.OfficerList",
	"barrier.ShareClaimBegin",
	"barrier.ShareClaimComplete",
	"barrier.RecoveryOfficerRegister",
	"barrier.RecoveryShareClaimBegin",
	"barrier.RecoveryShareClaimComplete",
	"barrier.QuorumBegin",
	"barrier.QuorumSubmit",
	"barrier.RekeyStart",
	"barrier.OfficerRevoke",

	// Ceremony (9)
	"ceremony.Initialize",
	"ceremony.Status",
	"ceremony.SignCSR",

	// Tenant (12)
	"tenant.Create",
	"tenant.Get",
	"tenant.List",
	"tenant.Update",
	"cluster.IsolationPolicyGet",
	"cluster.IsolationPolicySet",
	"tenant.Delete",
	"tenant.UpdateQuotas",
	"tenant.UpdateEntitlements",
	"tenant.SetRegistration",
	"tenant.GetRegistration",
	"tenant.SetEnrollment",
	"tenant.GetEnrollment",
	"tenant.SetPlacementPolicy",
	"tenant.GetPlacementPolicy",
	"tenant.ListDeleted",
	"tenant.ReconcileDeleted",
	"volumepool.List",
	"volumepool.Get",
	"volumepool.Create",
	"volumepool.Update",
	"volumepool.Delete",
	"volumepool.ListTenants",
	"volumepool.MoveTenant",
	"volumepool.GetMove",
	"volumepool.CancelMove",
	"tenant.TrustAnchorAdd",
	"tenant.TrustAnchorList",
	"tenant.TrustAnchorRemove",
}

func TestBuildHandlers_RegistersAllMethods(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	for _, method := range expectedMethods {
		t.Run(method, func(t *testing.T) {
			if _, ok := srv.handlers[method]; !ok {
				t.Fatalf("method %q not registered in handlers map", method)
			}
		})
	}
}

func TestBuildHandlers_MethodCount(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	// 222 = 221 + mvcc.MovePrefix, the atomic prefix move (go-qrdb#926).
	// 221 = 218 + volumepool.MoveTenant, volumepool.GetMove and
	// volumepool.CancelMove, the tenant-move verbs (docs/volume-pools/api.md).
	// 218 = 216 + cluster.IsolationPolicyGet and cluster.IsolationPolicySet, the
	// cluster isolation floor (tenants:read, tenants:update:cross).
	// 216 = 207 + the nine group.* IAM group methods (go-qrdb#1651).
	// 207 = 206 + role.ListPermissionCatalog (docs/18 V12).
	// 206 = 203 + cert.DelegationPolicyPut, cert.DelegationPolicyList and
	// cert.DelegationPolicyDelete, the tenant's standing delegation policy
	// under which the node mints delegations (docs/identity-rbac).
	// 203 = 202 + role.ReconcileBuiltInAllTenants, the platform operator's
	// all-tenant built-in role reconcile (roles:reconcile_all).
	// 202 = 201 + vector.UpdateNamespace, the in-place namespace update
	// that keeps every vector (docs/vectors).
	// 201 = 200 + barrier.ChangePassphrase, the supported passphrase change
	// of the system barrier (docs/barrier-seal).
	// 200 = 198 + user.Suspend and user.Unsuspend, the suspension verbs
	// granted beside user.Enable and user.Disable (docs/identity-rbac).
	// 198 = 197 + role.Authorize, the server-side Authorize decision,
	// identity-gated with permissions:resolve for another identity.
	// 197 = 196 + role.ListOwnPermissions, the authenticated caller's own
	// effective permissions, identity-gated (docs/identity-rbac).
	// 196 = 195 + admin.TransferLeadership, handing a shard's leadership to a
	// named voter and waiting until it leads (docs/clustering).
	// 195 = 194 + cert.Delegate, a tenant-issued delegation certificate for a
	// service principal (docs/certificate-authority).
	// 194 = 193 + admin.GetStateHashes, every local replica's applied index
	// and state digest (docs/clustering).
	// 193 = 192 + admin.GetReplicaStates, each replica's applied index and
	// state-machine hash on the answering node (docs/clustering).
	// 192 = 187 + 5 verbs for the member-side CSR approval queue, observer
	// join mode, and identity retirement (docs/clustering):
	// admin.AddObserverMember (add a replica as a non-voting observer rather
	// than a voter, promoted later with admin.PromoteMember),
	// admin.ListPendingJoinRequests, admin.ApproveJoinRequest and
	// admin.RejectJoinRequest (reviewing a tokenless CSR queued by
	// pkg/clusterenroll's approval path), and admin.RetireJoinIdentity
	// (permanently refusing any future admission for a node identity).
	// 187 = 186 + admin.PromoteMember, promoting a committed observer of a
	// shard to a voter in place (docs/clustering).
	// 186 = 183 + cert.Issue and cert.Enroll replacing the single retired
	// cert.Generate (net +1), plus tenant.TrustAnchorAdd/List/Remove (+3),
	// minus cert.Export (-1): the tenant-onboarding verbs.
	// 183 = 174 + 4 chunked import session verbs (batch.ImportBegin/
	// ImportAppend/ImportCommit/ImportAbort) - 1 for the retired
	// batch.Import, the single-message RPC these four replace on a
	// dataset bigger than one pre-auth-capped message
	// (docs/transactions/architecture.md "Import session", go-qrdb#576
	// part 2)
	// + the 9 volumepool.* verbs (docs/volume-pools/api.md): List, Get,
	// Create, Update, Delete, ListTenants, and the tenant-move verbs
	// MoveTenant, GetMove, CancelMove.
	// cert.Export is retired entirely: encoding a PKCS#12 archive needs
	// the private key, and no private key may reach a node (go-qrdb
	// security review). The archive is now built LOCALLY, in the CLI and the
	// desktop app, through the exported pkg/cert.EncodePKCS12 -- never over
	// any transport. Server-side keygen (cert.Generate) is gone too.
	// 174 = 171 + 3 verbs added independently on top of the shared 171
	// baseline below, none of which replaces another: barrier.ClusterUnseal,
	// the authorized cluster-unseal record (docs/barrier-seal);
	// db.BarrierOfficerUnenrol, removing a database holder before its
	// custody is initialized (docs/databases/api.md); and
	// admin.MintJoinToken, the member-side CSR join-token mint verb (B5/B7,
	// go-qrdb cluster-join-token work).
	// 171 = 162 + the 9 db.Barrier* share-holder verbs of a Shamir database
	// barrier (docs/databases/api.md). audit.VerifyChain, the Tier-1
	// audit-chain verification, is also outside this table: it is registered
	// only when the server has an audit logger, and this one has none.
	// 162 = 172 - 14 share verbs retired by the unified share-holder quorum
	// (7 barrier, 7 ceremony; 3 tenant ones sat outside this table) + the 4
	// barrier quorum/rekey/revoke verbs that replace them. Every share is now
	// submitted by an authenticated holder through barrier.QuorumSubmit.
	// The 172 was 170 + admin.GetNodeCompaction and admin.SetNodeCompaction,
	// the platform's node-keyspace compaction policy (docs/key-value).
	// The 170 was 169 + db.UpdateCompaction, a database's scheduled-compaction
	// policy (docs/key-value).
	// The 169 was 168 + db.UpdateSQL, a database's SQL concurrency mode
	// (docs/row-locking).
	// The 168 was 166 + tenant.ListDeleted and tenant.ReconcileDeleted, the retired
	// tenant id listing and the node-local residue reconcile (go-qrdb#470,
	// go-qrdb#469).
	// The 166 was 165 prior unary handlers + user.RemoveCertBinding, the withdrawal
	// counterpart of user.AddCertBinding and the only way to unenroll a key
	// (go-qrdb#518).
	// The 165 was 164 plus role.ReconcileBuiltIn, the one
	// sanctioned writer to a built-in role's permissions (go-qrdb#354).
	// The 164 was 161 plus the 3 guarded write verbs (kv.PutIfAbsent,
	// kv.CompareAndDelete, kv.CompareAndSwap — go-qrdb#124), and the 161 was
	// 160 plus user.GetByEmail, the canonical login-key lookup (go-qrdb#190).
	// The 2 watch methods remain on the streaming path, not the unary table.
	// 220 = 219 + user.ActivateWithCertBinding (go-qrdb#1764), and 221 = 220
	// + user.ActivatePending (go-qrdb#1765).
	// 223 = 221 + cluster.IsolationPolicyGet and cluster.IsolationPolicySet
	// (the 218 = 216 + 2 step above, counted on the strict-isolation row).
	// 224 = 223 + mvcc.MovePrefix (go-qrdb#926).
	// 226 = 224 + tenant.SetRegistration and tenant.GetRegistration (go-qrdb#1861).
	// 227 = 226 + user.Register, the public registration verb (go-qrdb#1861).
	// 226 = 225 + admin.WithdrawFeature, the operator's withdrawal of a
	// cluster feature activation (go-qrdb#2124).
	// 228 = 226 + tenant.SetPlacementPolicy and tenant.GetPlacementPolicy
	// (go-qrdb#2210).
	// 230 = 228 + tenant.SetEnrollment and tenant.GetEnrollment (go-qrdb#2165).
	// 232 = 230 + the two cluster isolation-policy verbs named at 223, which
	// the steps after it do not count (go-qrdb#1565).
	const wantCount = 232
	if got := len(srv.handlers); got != wantCount {
		t.Fatalf("handler count = %d, want %d", got, wantCount)
	}
}

func TestBuildHandlers_NoDuplicates(t *testing.T) {
	// If buildHandlers registered the same key twice, the second
	// registration would silently overwrite the first. Verify that the
	// total number of handlers equals the expected method list length.
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	if len(srv.handlers) != len(expectedMethods) {
		t.Fatalf("handler count (%d) != expected method count (%d); "+
			"possible duplicate registration", len(srv.handlers), len(expectedMethods))
	}

	// Also verify every expected method is present (catches both
	// duplicates and missing methods).
	for _, method := range expectedMethods {
		if _, ok := srv.handlers[method]; !ok {
			t.Errorf("expected method %q not found in handlers map", method)
		}
	}
}

func TestBuildHandlers_AllHandlersCallable(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	for method, handler := range srv.handlers {
		t.Run(method, func(t *testing.T) {
			if handler == nil {
				t.Fatalf("handler for method %q is nil", method)
			}
		})
	}
}

func TestBuildHandlers_NoExtraMethods(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	expectedSet := make(map[string]struct{}, len(expectedMethods))
	for _, m := range expectedMethods {
		expectedSet[m] = struct{}{}
	}

	for method := range srv.handlers {
		if _, ok := expectedSet[method]; !ok {
			t.Errorf("unexpected method %q registered in handlers map", method)
		}
	}
}

func TestBuildHandlers_CategoryCounts(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	categories := map[string]int{
		"kv":       0,
		"admin":    0,
		"mvcc":     0,
		"tx":       0,
		"batch":    0,
		"watch":    0,
		"lease":    0,
		"lock":     0,
		"index":    0,
		"ts":       0,
		"vector":   0,
		"user":     0,
		"role":     0,
		"cert":     0,
		"barrier":  0,
		"ceremony": 0,
		"tenant":   0,
		"sql":      0,
	}

	for method := range srv.handlers {
		for i := range method {
			if method[i] == '.' {
				prefix := method[:i]
				if _, ok := categories[prefix]; ok {
					categories[prefix]++
				}
				break
			}
		}
	}

	expectedCounts := map[string]int{
		"kv":       8,
		"admin":    25,
		"mvcc":     8,
		"tx":       1,
		"batch":    5,
		"lease":    5,
		"lock":     6,
		"index":    5,
		"ts":       10,
		"vector":   21,
		"user":     17,
		"role":     15,
		"cert":     8,
		"barrier":  22,
		"ceremony": 3,
		"tenant":   18,
		"sql":      1,
	}

	for cat, want := range expectedCounts {
		t.Run(cat, func(t *testing.T) {
			if got := categories[cat]; got != want {
				t.Fatalf("category %q has %d handlers, want %d", cat, got, want)
			}
		})
	}
}

func TestBuildHandlers_Idempotent(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	firstCount := len(srv.handlers)

	// Call buildHandlers again; it should replace the map entirely
	// without accumulating extra entries.
	srv.buildHandlers()

	if got := len(srv.handlers); got != firstCount {
		t.Fatalf("handler count after second buildHandlers = %d, want %d", got, firstCount)
	}
}
