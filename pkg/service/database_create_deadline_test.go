// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// createDeadlineWatchdog is how long a test waits for a create bounded by a
// short deadline to answer. A create that is not bounded blocks until the
// watchdog fires, which is the defect these tests pin.
const createDeadlineWatchdog = 5 * time.Second

// stallingQuotaUsage stands in for a quota-usage store whose shard has no
// leader: reserving the replica budget blocks until the caller's context
// ends, as a consensus proposal does. It records each raft-group release
// and whether the context it ran under was still live.
type stallingQuotaUsage struct {
	mu           sync.Mutex
	raftReserved int64
	releases     []error
}

func (s *stallingQuotaUsage) IncrementQuotaUsage(ctx context.Context, _ string, res quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	if res == quota.ResourceTotalReplicas {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if res == quota.ResourceRaftGroups {
		s.raftReserved += delta
	}
	return nil, nil
}

func (s *stallingQuotaUsage) DecrementQuotaUsage(ctx context.Context, _ string, res quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if res == quota.ResourceRaftGroups {
		s.raftReserved -= delta
		s.releases = append(s.releases, ctx.Err())
	}
	return nil, nil
}

// stallingClearSealer is an active cluster sealer whose seal-record write
// cannot reach consensus: Clear signals entered, blocks until the caller's
// context ends, then sends the context's error on released.
type stallingClearSealer struct {
	*clustersealtest.Sealer
	entered  chan<- struct{}
	released chan<- error
}

func (s stallingClearSealer) Clear(ctx context.Context, _ clusterseal.Barrier, _ clusterseal.Principal) (clusterseal.Record, error) {
	s.entered <- struct{}{}
	<-ctx.Done()
	s.released <- ctx.Err()
	return clusterseal.Record{}, ctx.Err()
}

// newDeadlineRaftTenantService builds a raft-tenant DatabaseService whose
// replica reservation stalls, bounded by timeout.
func newDeadlineRaftTenantService(t *testing.T, usage QuotaUsageRecorder, timeout time.Duration) DatabaseServicer {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	info := &tenant.TenantInfo{ID: "racme", IsolationType: tenant.IsolationRaft, VolumePool: "default"}
	return NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: info}),
		WithTenantDataRootResolver(&fakeDataRootResolver{roots: map[string]string{info.ID: t.TempDir()}}),
		WithQuotaUsageRecorder(usage),
		WithDatabaseCreateTimeout(timeout),
	)
}

// createWithin runs create and fails the test if it does not answer within
// createDeadlineWatchdog.
func createWithin(t *testing.T, create func() (*database.DatabaseInfo, error)) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := create()
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(createDeadlineWatchdog):
		t.Fatalf("create did not answer within %v: it is not bounded by the service's create deadline", createDeadlineWatchdog)
		return nil
	}
}

func TestCreateForTenant_StalledConsensus_AnswersWithTimeoutError(t *testing.T) {
	usage := &stallingQuotaUsage{}
	svc := newDeadlineRaftTenantService(t, usage, 50*time.Millisecond)
	ctx := tenant.WithTenantID(context.Background(), "racme")

	err := createWithin(t, func() (*database.DatabaseInfo, error) {
		return svc.CreateForTenant(ctx, testDBConfig("app"))
	})

	var timeoutErr *DatabaseCreateTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("err = %v (%T), want *DatabaseCreateTimeoutError", err, err)
	}
	if timeoutErr.Name != "app" || timeoutErr.Timeout != 50*time.Millisecond {
		t.Errorf("timeout error = %+v, want Name app, Timeout 50ms", timeoutErr)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want it to wrap the step's context.DeadlineExceeded", err)
	}
}

func TestCreateForTenant_StalledConsensus_ReleasesReservationsUnderLiveContext(t *testing.T) {
	usage := &stallingQuotaUsage{}
	svc := newDeadlineRaftTenantService(t, usage, 50*time.Millisecond)
	ctx := tenant.WithTenantID(context.Background(), "racme")

	if err := createWithin(t, func() (*database.DatabaseInfo, error) {
		return svc.CreateForTenant(ctx, testDBConfig("app"))
	}); err == nil {
		t.Fatal("create succeeded, want the deadline to end it")
	}

	usage.mu.Lock()
	defer usage.mu.Unlock()
	if usage.raftReserved != 0 {
		t.Errorf("raft-group usage after the failed create = %d, want 0 (reservation released)", usage.raftReserved)
	}
	if len(usage.releases) != 1 || usage.releases[0] != nil {
		t.Errorf("release contexts = %v, want one release under a live context", usage.releases)
	}
}

func TestCreateForTenant_CallerCancelled_ReturnsCallerError(t *testing.T) {
	usage := &stallingQuotaUsage{}
	svc := newDeadlineRaftTenantService(t, usage, time.Minute)
	ctx, cancel := context.WithCancel(tenant.WithTenantID(context.Background(), "racme"))
	time.AfterFunc(20*time.Millisecond, cancel)

	err := createWithin(t, func() (*database.DatabaseInfo, error) {
		return svc.CreateForTenant(ctx, testDBConfig("app"))
	})

	var timeoutErr *DatabaseCreateTimeoutError
	if errors.As(err, &timeoutErr) {
		t.Fatalf("err = %v, want the caller's own cancellation, not the service deadline", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// TestCreateWithCredentials_StalledSealRecord_RollsBackAndAnswers pins that
// the service's create deadline releases a stalled seal-record write, and
// that the create then rolls back and answers. The deadline covers the whole
// create, the manager's catalog-record write included: that write is a
// consensus step, which is what the deadline exists to bound. The test runs
// in a synctest bubble, so its fake clock advances only while every
// goroutine in it is durably blocked: the manager's disk and catalog work
// before the seal-record write takes no time on the deadline's clock however
// loaded the host is, and the deadline fires only once the stalled write is
// all that waits. The rollback runs under database.DropRollbackContext, and
// its file and directory fsyncs likewise take no fake time.
func TestCreateWithCredentials_StalledSealRecord_RollsBackAndAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
		mgr := databasetest.NewManager(logger, t.TempDir())
		t.Cleanup(func() { _ = mgr.Close() })
		entered := make(chan struct{}, 1)
		released := make(chan error, 1)
		svc := NewDatabaseService(mgr,
			WithDatabaseClusterSealer(stallingClearSealer{Sealer: clustersealtest.New(true), entered: entered, released: released}),
			WithDatabaseCreateTimeout(50*time.Millisecond),
		)
		dc, ok := svc.(DatabaseCredentialCreator)
		if !ok {
			t.Fatalf("%T is not a DatabaseCredentialCreator", svc)
		}

		done := make(chan error, 1)
		go func() {
			_, err := dc.CreateWithCredentials(context.Background(), testDBConfig("app"), seal.Credentials{})
			done <- err
		}()

		// The manager's create runs first, on the deadline's clock; its disk
		// and catalog work never blocks durably, so the bubble's clock stands
		// still until the seal-record write is all that is left waiting.
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("create answered %v before reaching the seal-record write", err)
		case <-time.After(createDeadlineWatchdog):
			t.Fatalf("create did not reach the seal-record write within %v", createDeadlineWatchdog)
		}
		select {
		case err := <-released:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("seal-record write released by %v, want the create deadline's context.DeadlineExceeded", err)
			}
		case <-time.After(createDeadlineWatchdog):
			t.Fatalf("seal-record write not released within %v: it is not bounded by the service's create deadline", createDeadlineWatchdog)
		}

		var err error
		select {
		case err = <-done:
		case <-time.After(database.DropRollbackTimeout + createDeadlineWatchdog):
			t.Fatalf("create did not answer within the rollback bound %v after its deadline", database.DropRollbackTimeout)
		}
		var timeoutErr *DatabaseCreateTimeoutError
		if !errors.As(err, &timeoutErr) {
			t.Fatalf("err = %v (%T), want *DatabaseCreateTimeoutError", err, err)
		}
		if _, gerr := mgr.Get("app"); gerr == nil {
			t.Error("database app still exists after its create timed out, want it rolled back")
		}
	})
}

func TestWithDatabaseCreateTimeout_DefaultsAndIgnoresNonPositive(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })

	for _, tc := range []struct {
		name string
		opts []DatabaseServiceOption
		want time.Duration
	}{
		{"default", nil, DefaultDatabaseCreateTimeout},
		{"override", []DatabaseServiceOption{WithDatabaseCreateTimeout(3 * time.Second)}, 3 * time.Second},
		{"zero ignored", []DatabaseServiceOption{WithDatabaseCreateTimeout(0)}, DefaultDatabaseCreateTimeout},
		{"negative ignored", []DatabaseServiceOption{WithDatabaseCreateTimeout(-time.Second)}, DefaultDatabaseCreateTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := NewDatabaseService(mgr, tc.opts...).(*DatabaseService)
			if svc.createTimeout != tc.want {
				t.Fatalf("createTimeout = %v, want %v", svc.createTimeout, tc.want)
			}
		})
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// dbSvcHolder is one database share holder's client side.
type dbSvcHolder struct {
	name     string
	key      *ecdsa.PrivateKey
	csr      []byte
	thumb    string
	envelope []byte
}

func newDBSvcHolder(t *testing.T, name string) *dbSvcHolder {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "ignored"}}, key)
	if err != nil {
		t.Fatal(err)
	}
	return &dbSvcHolder{name: name, key: key, csr: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})}
}

// dbAdminCtx is a context authenticated as a database admin of tenantID.
func dbAdminCtx(tenantID string) context.Context {
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "db-admin", TenantID: tenantID})
	return tenant.WithTenantID(ctx, tenantID)
}

// newHolderDatabaseService is a database service whose barrier manager has
// share-holder custody wired, with a 2-of-2 Shamir database "vault" created
// in tenant acme on a dedicated store.
func newHolderDatabaseService(t *testing.T) (*DatabaseService, *database.Manager) {
	t.Helper()
	return newAuditedHolderDatabaseService(t, nil)
}

// newAuditedHolderDatabaseService is newHolderDatabaseService with trail as
// the holder authority's compliance audit trail.
func newAuditedHolderDatabaseService(t *testing.T, trail audit.AuditLogger) (*DatabaseService, *database.Manager) {
	t.Helper()
	svc, mgr := newTestDatabaseServiceWithBarrier(t)
	ca, _ := ceremonytest.NewCA(t, "Database Holder CA")
	svc.barrierMgr.SetHolderDeps(ceremony.HolderDeps{CA: ca, TrustDomain: ceremonyTrustDomain, Audit: trail})
	// Created through the manager: a tenant-scoped create discards a
	// caller-supplied data directory and only a volume or raft tenant gets a
	// dedicated store, which this test does not need to provision.
	cfg := database.DatabaseConfig{
		TenantID: "acme", Name: "vault", Backend: database.BackendMemory,
		DataDir: t.TempDir(),
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModeShamir, SharesRequired: 2, SharesTotal: 2},
	}
	if _, err := mgr.CreateWithCredentials(context.Background(), cfg, seal.Credentials{}); err != nil {
		t.Fatalf("create: %v", err)
	}
	return svc, mgr
}

// submitDBSvc answers the mtls factor and submits h's share to op.
func submitDBSvc(t *testing.T, svc *DatabaseService, ctx context.Context, op seal.QuorumOp, h *dbSvcHolder) (*QuorumOutcomeInfo, error) {
	t.Helper()
	ch, err := svc.DatabaseBarrierQuorumBegin(ctx, "vault", &QuorumBeginRequest{Op: op, Username: h.name})
	if err != nil {
		return nil, err
	}
	sig, err := mtls.SignChallenge(h.key, ch.ChallengeID, ch.MethodData[mtls.MethodDataPurpose], ch.Nonce)
	if err != nil {
		t.Fatal(err)
	}
	env, err := ceremony.ParseShareEnvelope(h.envelope)
	if err != nil {
		t.Fatal(err)
	}
	share, err := env.OpenWithKey(h.key)
	if err != nil {
		t.Fatal(err)
	}
	return svc.DatabaseBarrierQuorumSubmit(ctx, "vault", &QuorumSubmitRequest{
		Op: op, Username: h.name, ChallengeID: ch.ChallengeID, Factor: ch.Factor, Response: sig, Share: share,
	})
}

// claimedDatabaseHolders enrols alice and bob on "vault", initializes it
// 2-of-2 and has both claim their envelopes.
func claimedDatabaseHolders(t *testing.T, svc *DatabaseService, ctx context.Context) []*dbSvcHolder {
	t.Helper()
	holders := []*dbSvcHolder{newDBSvcHolder(t, "alice"), newDBSvcHolder(t, "bob")}
	for _, h := range holders {
		res, err := svc.DatabaseBarrierOfficerRegister(ctx, "vault", &BarrierOfficerRegisterRequest{Username: h.name, Role: seal.RoleCustodian, CSRPEM: h.csr})
		if err != nil {
			t.Fatalf("register %s: %v", h.name, err)
		}
		cert, err := mtls.ParseCertificatePEM(res.CertPEM)
		if err != nil {
			t.Fatal(err)
		}
		h.thumb = mtls.Thumbprint(cert.Raw)
	}
	list, err := svc.DatabaseBarrierOfficerList(ctx, "vault")
	if err != nil || len(list) != 2 {
		t.Fatalf("list = %d, %v", len(list), err)
	}

	info, err := svc.DatabaseBarrierShamirInitialize(ctx, "vault", "")
	if err != nil || info.Threshold != 2 || info.TotalShares != 2 || info.ShareCount != 2 {
		t.Fatalf("initialize = %+v, %v", info, err)
	}
	for _, h := range holders {
		ch, err := svc.DatabaseBarrierShareClaimBegin(ctx, "vault", h.name, h.thumb)
		if err != nil {
			t.Fatal(err)
		}
		nonce, err := hex.DecodeString(ch.NonceHex)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := ceremony.SignShareClaim(h.key, ceremony.DatabaseClaimLabel("vault"), h.name, nonce)
		if err != nil {
			t.Fatal(err)
		}
		res, err := svc.DatabaseBarrierShareClaimComplete(ctx, "vault", h.name, ch.NonceHex, sig, h.thumb)
		if err != nil {
			t.Fatal(err)
		}
		h.envelope = res.Envelope
	}
	return holders
}

// TestDatabaseHolders_Lifecycle drives a Shamir database's holders through
// the database service: enrolment, initialization, claims, a quorum seal and
// unseal reflected on the database's status, and a rekey whose scheme is
// recorded.
func TestDatabaseHolders_Lifecycle(t *testing.T) {
	svc, mgr := newHolderDatabaseService(t)
	ctx := dbAdminCtx("acme")

	holders := claimedDatabaseHolders(t, svc, ctx)

	if err := svc.SealDatabase(ctx, "vault"); !errors.Is(err, seal.ErrShamirBarrierRequiresQuorum) {
		t.Fatalf("single-caller seal = %v, want ErrShamirBarrierRequiresQuorum", err)
	}
	for _, h := range holders {
		if _, err := submitDBSvc(t, svc, ctx, seal.OpSeal, h); err != nil {
			t.Fatal(err)
		}
	}
	if db, _ := mgr.Get("vault"); db.Status() != database.StatusSealed {
		t.Fatalf("status after a seal quorum = %q, want sealed", db.Status())
	}
	for _, h := range holders {
		if _, err := submitDBSvc(t, svc, ctx, seal.OpUnseal, h); err != nil {
			t.Fatal(err)
		}
	}
	if db, _ := mgr.Get("vault"); db.Status() != database.StatusOpen {
		t.Fatalf("status after an unseal quorum = %q, want open", db.Status())
	}

	round, err := svc.DatabaseBarrierRekeyStart(ctx, "vault", 2, "")
	if err != nil || round == nil {
		t.Fatalf("rekey start = %+v, %v", round, err)
	}
	var out *QuorumOutcomeInfo
	for _, h := range holders {
		if out, err = submitDBSvc(t, svc, ctx, seal.OpRekey, h); err != nil {
			t.Fatal(err)
		}
	}
	if !out.Complete || out.Rekey == nil {
		t.Fatalf("rekey outcome = %+v", out)
	}
	if db, _ := mgr.Get("vault"); db.Config().Barrier.SharesRequired != 2 || db.Config().Barrier.SharesTotal != 2 {
		t.Fatalf("recorded scheme = %+v", db.Config().Barrier)
	}

	var breaks *seal.RevocationBreaksQuorumError
	if _, err := svc.DatabaseBarrierOfficerRevoke(ctx, "vault", "bob", 2); !errors.As(err, &breaks) {
		t.Fatalf("revoking below the threshold = %v, want RevocationBreaksQuorumError", err)
	}
}

// TestDatabaseHolders_Refusals pins the checks every holder operation
// shares: another tenant is refused before it learns anything, a database
// with no Shamir barrier has no holders, and a missing request is refused.
func TestDatabaseHolders_Refusals(t *testing.T) {
	svc, _ := newHolderDatabaseService(t)
	other := dbAdminCtx("globex")
	ctx := dbAdminCtx("acme")

	// Another tenant's database is indistinguishable from a missing one.
	var denied *database.NotFoundError
	if _, err := svc.DatabaseBarrierOfficerList(other, "vault"); !errors.As(err, &denied) {
		t.Fatalf("another tenant's list = %v, want NotFoundError", err)
	}
	if _, err := svc.DatabaseBarrierShamirInitialize(other, "vault", ""); !errors.As(err, &denied) {
		t.Fatalf("another tenant's initialize = %v, want NotFoundError", err)
	}
	if _, err := svc.DatabaseBarrierQuorumSubmit(other, "vault", &QuorumSubmitRequest{Op: seal.OpUnseal, Username: "alice", Share: []byte("s")}); !errors.As(err, &denied) {
		t.Fatalf("another tenant's submission = %v, want NotFoundError", err)
	}

	if _, err := svc.DatabaseBarrierOfficerRegister(ctx, "vault", nil); !errors.Is(err, ErrNilRequest) {
		t.Fatalf("nil registration = %v, want ErrNilRequest", err)
	}
	if _, err := svc.DatabaseBarrierQuorumBegin(ctx, "vault", nil); !errors.Is(err, ErrNilRequest) {
		t.Fatalf("nil quorum begin = %v, want ErrNilRequest", err)
	}
	if _, err := svc.DatabaseBarrierQuorumSubmit(ctx, "vault", nil); !errors.Is(err, ErrNilRequest) {
		t.Fatalf("nil submission = %v, want ErrNilRequest", err)
	}
	if _, err := svc.DatabaseBarrierOfficerRevoke(ctx, "vault", "", 2); !errors.Is(err, ceremony.ErrMissingUsername) {
		t.Fatalf("revoke without a username = %v, want ErrMissingUsername", err)
	}

	plain := database.DatabaseConfig{Name: "plain", Backend: database.BackendMemory}
	if _, err := svc.CreateForTenant(ctx, plain); err != nil {
		t.Fatal(err)
	}
	var notShamir *database.NotShamirBarrierError
	if _, err := svc.DatabaseBarrierOfficerList(ctx, "plain"); !errors.As(err, &notShamir) {
		t.Fatalf("holders of a database with no Shamir barrier = %v, want NotShamirBarrierError", err)
	}

	noBarrier, ok := NewDatabaseService(databasetest.NewManager(nil, t.TempDir())).(*DatabaseService)
	if !ok {
		t.Fatal("not a *DatabaseService")
	}
	if _, err := noBarrier.Create(testDBConfig("x")); err != nil {
		t.Fatal(err)
	}
	var notConfigured *BarrierManagerNotConfiguredError
	if _, err := noBarrier.DatabaseBarrierOfficerList(context.Background(), "x"); !errors.As(err, &notConfigured) {
		t.Fatalf("a node with no barrier manager = %v", err)
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// This is the end-to-end statement of go-qrdb#412: a database dropped and
// recreated under the same name must inherit nothing.
//
// The stack here is the production one minus the transport: a real
// database.Manager over a temp directory, a real KeyspaceReclaimService over
// a shared store, and the real DatabaseService in front of both -- wired the
// way pkg/server/lifecycle.BuildServices wires them.
//
// The collection service is built over a NAMESPACED view of that store,
// because that is how the server builds it: go-qrdb#441 moved the collection
// surface behind the per-(tenant, database) resolver, so its keys land under
// "<tenant>/<db>/" like every other engine's. This double used to hand it the
// bare store, which made it a model of the PRE-#441 server -- and a reclaim
// test written against that model measured the wrong layout. It is the double
// that was wrong, not the layout.

// dropTeardownStack is the whole stack a DROP DATABASE traverses.
type dropTeardownStack struct {
	db    DatabaseServicer
	store *memoryKVSvc
	// colls holds one collection service per database, each over that
	// database's namespaced view -- the per-(tenant, database) resolution the
	// server performs on every request.
	colls map[string]*CollectionService
	// kv writes through the composite namespace exactly as a registry-
	// resolved KVServicer does, so a test writes what production writes
	// without standing up pkg/server's namespaced wrappers.
	kv func(ctx context.Context, tenantID, db, key string, value []byte) error
}

func newDropTeardownStack(t *testing.T) *dropTeardownStack {
	t.Helper()
	store := newMemoryKVSvc()
	mgr := databasetest.NewManager(nil, t.TempDir())
	mgr.SetKeyspaceReclaimer(NewKeyspaceReclaimService(ReclaimTarget{KV: store}))
	t.Cleanup(func() { _ = mgr.Close() })

	return &dropTeardownStack{
		db:    NewDatabaseService(mgr),
		store: store,
		colls: make(map[string]*CollectionService),
		kv: func(ctx context.Context, tenantID, db, key string, value []byte) error {
			return store.view(tenantID, db).Put(ctx, key, value)
		},
	}
}

// coll resolves the collection service serving name, building it over that
// database's namespaced view on first use.
func (s *dropTeardownStack) coll(name string) *CollectionService {
	if c, ok := s.colls[name]; ok {
		return c
	}
	c := NewCollectionService(s.store.view(tenantid.System, name))
	s.colls[name] = c
	return c
}

// populate creates the named database and fills it the way a user would: a
// plain key and a collection holding one document.
func (s *dropTeardownStack) populate(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	_, err := s.db.Create(database.DatabaseConfig{
		Name: name, Backend: database.BackendMemory,
	})
	require.NoError(t, err)
	require.NoError(t, s.kv(ctx, tenantid.System, name, "greeting", []byte("hello")))
	_, err = s.coll(name).CreateCollection(ctx, &CreateCollectionRequest{Database: name, Name: "users"})
	require.NoError(t, err)
	_, err = s.coll(name).InsertDocument(ctx, &InsertDocumentRequest{
		Database: name, Collection: "users", Document: map[string]interface{}{"who": "alice"},
	})
	require.NoError(t, err)
}

// TestDatabaseService_Drop_RecreatedNameInheritsNothing is the measurement
// go-qrdb#412 asked for, and the answer it gave before the fix was total
// inheritance -- not the partial inheritance go-qrdb#411 found one level
// down. Every key, every collection and every document survived the drop,
// and a database recreated under the same name re-attached to all of it:
//
//	create mydb, put greeting=hello, create collection users, insert 1 doc
//	drop mydb        -> store still holds all three keys
//	create mydb      -> Get(greeting) = "hello"
//	                    ListCollections(mydb) = [users]
//	                    ListDocuments(mydb, users) = 1 document
//
// The issue read that from the code and asked for it to be measured before
// anything was changed. It is, and it was accurate.
func TestDatabaseService_Drop_RecreatedNameInheritsNothing(t *testing.T) {
	ctx := context.Background()
	s := newDropTeardownStack(t)

	s.populate(t, ctx, "mydb")
	require.NoError(t, s.db.Drop(ctx, "mydb"))

	// Recreate under the same name and ask it what it holds.
	_, err := s.db.Create(database.DatabaseConfig{
		Name: "mydb", Backend: database.BackendMemory,
	})
	require.NoError(t, err)

	_, err = s.store.Get(ctx, tenant.ComposeNamespace(tenantid.System, "mydb")+"greeting")
	var notFound *KeyNotFoundError
	assert.ErrorAs(t, err, &notFound, "a recreated database must not inherit its predecessor's keys")

	list, err := s.coll("mydb").ListCollections(ctx, &ListCollectionsRequest{Database: "mydb"})
	require.NoError(t, err)
	assert.Empty(t, list.Collections, "a recreated database must not inherit its predecessor's collections")
}

// TestDatabaseService_Drop_LeavesEveryOtherDatabaseAlone is the control that
// makes the test above mean something: a teardown that emptied the whole
// store would also pass it.
func TestDatabaseService_Drop_LeavesEveryOtherDatabaseAlone(t *testing.T) {
	ctx := context.Background()
	s := newDropTeardownStack(t)

	s.populate(t, ctx, "mydb")
	s.populate(t, ctx, "otherdb")

	require.NoError(t, s.db.Drop(ctx, "mydb"))

	v, err := s.store.Get(ctx, tenant.ComposeNamespace(tenantid.System, "otherdb")+"greeting")
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), v)

	list, err := s.coll("otherdb").ListCollections(ctx, &ListCollectionsRequest{Database: "otherdb"})
	require.NoError(t, err)
	assert.Len(t, list.Collections, 1)

	docs, err := s.coll("otherdb").ListDocuments(ctx, &ListDocumentsRequest{Database: "otherdb", Collection: "users"})
	require.NoError(t, err)
	assert.Len(t, docs.Documents, 1)
}

// TestDatabaseService_Drop_ReclaimsTheDocumentsAndTheCatalog names the two
// halves separately, because they are reclaimed by different prefixes and a
// teardown that got only one of them would leave either orphaned documents or
// a collection that lists but cannot be read.
func TestDatabaseService_Drop_ReclaimsTheDocumentsAndTheCatalog(t *testing.T) {
	ctx := context.Background()
	s := newDropTeardownStack(t)
	s.populate(t, ctx, "mydb")

	// Both halves are INSIDE the composite namespace, which is where the
	// collection surface has written since it moved behind the
	// per-(tenant, database) resolver. Asserting the root-keyed prefixes here
	// would be asserting a layout nothing writes any more.
	ns := tenant.ComposeNamespace(tenantid.System, "mydb")
	meta, err := s.store.List(ctx, ns+collectionMetadataPrefix+"mydb/")
	require.NoError(t, err)
	require.Len(t, meta, 1)
	docs, err := s.store.List(ctx, ns+collectionDataPrefix+"mydb:")
	require.NoError(t, err)
	require.Len(t, docs, 1)

	require.NoError(t, s.db.Drop(ctx, "mydb"))

	meta, err = s.store.List(ctx, ns+collectionMetadataPrefix+"mydb/")
	require.NoError(t, err)
	assert.Empty(t, meta, "the collection catalog entry must be reclaimed")
	docs, err = s.store.List(ctx, ns+collectionDataPrefix+"mydb:")
	require.NoError(t, err)
	assert.Empty(t, docs, "the documents must be reclaimed")
}

// TestDatabaseService_Drop_LeavesPreNamespaceResidueInPlace is go-qrdb#481 at
// the end of the same stack the reclamation test uses.
//
// Records written before the collection surface was tenant-scoped name a
// database and no tenant, so a drop cannot tell whose they are. They survive
// the drop -- and they survive it even when the dropping tenant is the only
// tenant in the deployment, because "the only tenant today" is not a fact
// about who wrote a key yesterday.
func TestDatabaseService_Drop_LeavesPreNamespaceResidueInPlace(t *testing.T) {
	ctx := context.Background()
	s := newDropTeardownStack(t)
	s.populate(t, ctx, "mydb")

	// Residue in the pre-namespace layout, written straight at the store root
	// the way the old server-wide collection service wrote it.
	for _, k := range []string{
		collectionMetadataPrefix + "mydb/legacy",
		collectionDataPrefix + "mydb:legacy/1",
	} {
		require.NoError(t, s.store.Put(ctx, k, []byte("v")))
	}

	require.NoError(t, s.db.Drop(ctx, "mydb"))

	for _, prefix := range LegacyCollectionKeyPrefixes("mydb") {
		keys, err := s.store.ListAll(ctx, prefix)
		require.NoError(t, err)
		assert.NotEmpty(t, keys,
			"the drop deleted unattributable residue under %q; it is the only thing left to export", prefix)
	}
}

// TestDatabaseService_Drop_UnknownDatabaseIsStillNotFound pins that the fix
// did not change the not-found contract: a drop names a database, and naming
// one that does not exist is an error, not a silent success.
func TestDatabaseService_Drop_UnknownDatabaseIsStillNotFound(t *testing.T) {
	s := newDropTeardownStack(t)

	err := s.db.Drop(context.Background(), "phantom")

	var want *database.NotFoundError
	assert.ErrorAs(t, err, &want)
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TestNamespacedKeyPrefixes_CoversEveryNamespacedShape pins the list itself.
// It is asserted exactly rather than by membership: a prefix silently dropped
// from it is a keyspace silently left behind by every drop.
func TestNamespacedKeyPrefixes_CoversEveryNamespacedShape(t *testing.T) {
	ns := tenant.ComposeNamespace("acme", "reports")

	assert.Equal(t, []string{
		ns,
		timeseries.KeyPrefixPoints + ns,
		timeseries.KeyPrefixMetricIndex + ns,
		timeseries.KeyPrefixRetention + ns,
	}, NamespacedKeyPrefixes(ns))
}

// TestNamespacedKeyPrefixes_OmitsTheTagIndex is the deliberate exclusion,
// stated as a test so a later "completeness" change has to argue with it. A
// tag index key is "idx:tag:" + tagKey + ":" + tagValue and carries no metric,
// so it belongs to every database at once and to none in particular.
func TestNamespacedKeyPrefixes_OmitsTheTagIndex(t *testing.T) {
	for _, p := range NamespacedKeyPrefixes(tenant.ComposeNamespace("acme", "reports")) {
		assert.False(t, strings.HasPrefix(p, timeseries.KeyPrefixTagIndex),
			"the tag index is not database-scoped and must not be reclaimed by a database drop")
	}
}

// TestNamespacedKeyPrefixes_EmptyNamespaceYieldsNothing holds the refusal that
// keeps a lost scope from becoming a store wipe: no namespace means no
// prefixes, never the empty prefix.
func TestNamespacedKeyPrefixes_EmptyNamespaceYieldsNothing(t *testing.T) {
	assert.Nil(t, NamespacedKeyPrefixes(""))
}

// TestLegacyCollectionKeyPrefixes_CoversCatalogAndDocuments names both halves
// of the pre-tenant-namespace layout. Nothing reclaims them, but the shape has
// to be spelled correctly for the tests that assert nothing does.
func TestLegacyCollectionKeyPrefixes_CoversCatalogAndDocuments(t *testing.T) {
	assert.Equal(t, []string{
		collectionMetadataPrefix + "reports/",
		collectionDataPrefix + "reports:",
	}, LegacyCollectionKeyPrefixes("reports"))
}

// TestLegacyCollectionKeyPrefixes_DoNotMatchASiblingByNamePrefix is the
// separator test: "reports" must not name "reportsarchive".
func TestLegacyCollectionKeyPrefixes_DoNotMatchASiblingByNamePrefix(t *testing.T) {
	for _, p := range LegacyCollectionKeyPrefixes("reports") {
		assert.False(t, strings.HasPrefix(collectionMetadataPrefix+"reportsarchive/users", p))
		assert.False(t, strings.HasPrefix(collectionDataPrefix+"reportsarchive:users/1", p))
	}
}

// TestLegacyCollectionKeyPrefixes_EmptyDatabaseYieldsNothing is the peer of
// the empty-namespace refusal.
func TestLegacyCollectionKeyPrefixes_EmptyDatabaseYieldsNothing(t *testing.T) {
	assert.Nil(t, LegacyCollectionKeyPrefixes(""))
}

// TestLegacyCollectionKeyPrefixes_CarryNoTenant is the reason nothing
// reclaims them, asserted rather than asserted-in-prose: a prefix that does
// not contain the tenant cannot be scoped to one, so any deletion of it is a
// deletion of every tenant's.
func TestLegacyCollectionKeyPrefixes_CarryNoTenant(t *testing.T) {
	for _, p := range LegacyCollectionKeyPrefixes("reports") {
		for _, tenantID := range []string{"acme", "globex", tenantid.System} {
			assert.NotContains(t, p, tenantID,
				"a prefix carrying a tenant could be scoped; this one deliberately cannot be")
		}
	}
}

// TestDatabaseIndexNamePrefixes_IsTheCompositeNamespaceOnly pins that the
// index catalog is addressed by the ONE shape that carries a tenant.
//
// The legacy "{database}." shape is deliberately absent: dropping an index
// named for a database and no tenant drops it for every tenant that has one.
func TestDatabaseIndexNamePrefixes_IsTheCompositeNamespaceOnly(t *testing.T) {
	ns := tenant.ComposeNamespace("acme", "reports")

	assert.Equal(t, []string{ns}, DatabaseIndexNamePrefixes(ns))
	assert.NotContains(t, DatabaseIndexNamePrefixes(ns), "reports.")
}

// TestDatabaseIndexNamePrefixes_EmptyScopeYieldsNothing holds the refusal on
// the third constructor too.
func TestDatabaseIndexNamePrefixes_EmptyScopeYieldsNothing(t *testing.T) {
	assert.Nil(t, DatabaseIndexNamePrefixes(""))
}

// TestReclaimErrors_CarryTheirSubjectAndCause covers the error vocabulary. An
// operator reading a failed drop needs to know which prefix, index or
// namespace refused and why, and errors.As/Is has to reach the cause.
func TestReclaimErrors_CarryTheirSubjectAndCause(t *testing.T) {
	cause := errors.New("store unreachable")

	tests := []struct {
		name     string
		err      error
		contains []string
		wrapped  bool
	}{
		{
			name:     "scope",
			err:      &ReclaimScopeError{TenantID: "acme", Database: ""},
			contains: []string{"unscoped", `"acme"`},
		},
		{
			name:     "store unavailable",
			err:      &ReclaimStoreUnavailableError{TenantID: "acme", Err: cause},
			contains: []string{`"acme"`, "store unreachable"},
			wrapped:  true,
		},
		{
			name:     "store unavailable without a cause",
			err:      &ReclaimStoreUnavailableError{TenantID: "acme"},
			contains: []string{`"acme"`},
		},
		{
			name:     "prefix",
			err:      &ReclaimPrefixError{Prefix: "acme/reports/", Op: "list", Err: cause},
			contains: []string{"list", `"acme/reports/"`, "store unreachable"},
			wrapped:  true,
		},
		{
			name:     "index",
			err:      &ReclaimIndexError{Name: "reports.users.email", Op: "drop", Err: cause},
			contains: []string{"drop", `"reports.users.email"`},
			wrapped:  true,
		},
		{
			name:     "vector",
			err:      &ReclaimVectorError{Namespace: "acme/reports/docs", Op: "delete", Err: cause},
			contains: []string{"delete", `"acme/reports/docs"`},
			wrapped:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.err.Error()
			require.NotEmpty(t, msg)
			assert.True(t, strings.HasPrefix(msg, "service: "), "error strings identify their origin: %q", msg)
			for _, want := range tc.contains {
				assert.Contains(t, msg, want)
			}
			assert.Equal(t, tc.wrapped, errors.Is(tc.err, cause), "Unwrap must reach the cause exactly when there is one")
		})
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TestDatabaseService_OtherTenantsDatabase_IndistinguishableFromMissing pins
// SEC-8(b): database names are still global, so a tenant addressing another
// tenant's database by name used to get a cross-tenant access denial where a
// name nobody holds got not-found -- an oracle telling it which names other
// tenants use. Every tenant-scoped operation must now answer another tenant's
// database exactly as it answers a missing one.
func TestDatabaseService_OtherTenantsDatabase_IndistinguishableFromMissing(t *testing.T) {
	svc, mgr := newTestDatabaseServiceWithBarrier(t)
	cfg := testDBConfig("acme-ledger")
	cfg.TenantID = "acme"
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create: %v", err)
	}
	intruder := tenant.WithTenantID(context.Background(), "globex")

	ops := map[string]func(name string) error{
		"GetForTenant":  func(n string) error { _, err := svc.GetForTenant(intruder, n); return err },
		"DropForTenant": func(n string) error { return svc.DropForTenant(intruder, n) },
		"UpdateProtocolForTenant": func(n string) error {
			_, err := svc.UpdateProtocolForTenant(intruder, n, database.ProtocolConfig{})
			return err
		},
		"UpdateEtcdForTenant": func(n string) error { _, err := svc.UpdateEtcdForTenant(intruder, n, nil); return err },
		"UpdateRaftForTenant": func(n string) error { _, err := svc.UpdateRaftForTenant(intruder, n, nil); return err },
		"UpdateBarrierForTenant": func(n string) error {
			_, err := svc.UpdateBarrierForTenant(intruder, n, nil)
			return err
		},
		"UpdateConnectionForTenant": func(n string) error {
			_, err := svc.UpdateConnectionForTenant(intruder, n, nil)
			return err
		},
		"SealDatabase":          func(n string) error { return svc.SealDatabase(intruder, n) },
		"UnsealDatabase":        func(n string) error { return svc.UnsealDatabase(intruder, n, seal.Credentials{}) },
		"DatabaseBarrierStatus": func(n string) error { _, err := svc.DatabaseBarrierStatus(intruder, n); return err },
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			owned := op("acme-ledger")
			missing := op("nobody-has-this")
			var nf *database.NotFoundError
			if !errors.As(owned, &nf) {
				t.Fatalf("%s on another tenant's database = %v (%T), want *database.NotFoundError", name, owned, owned)
			}
			if !errors.As(missing, &nf) {
				t.Fatalf("%s on a missing database = %v (%T), want *database.NotFoundError", name, missing, missing)
			}
			if strings.ReplaceAll(owned.Error(), "acme-ledger", "X") != strings.ReplaceAll(missing.Error(), "nobody-has-this", "X") {
				t.Errorf("answers differ: %q vs %q", owned, missing)
			}
		})
	}

	if _, err := mgr.Get("acme-ledger"); err != nil {
		t.Fatalf("the owner's database was affected: %v", err)
	}
}

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TestDatabaseHolders_RekeyOutcomeSurvivesAFailedSchemeRecord: a database
// rekey that reaches its quorum has completed. The barrier holds the new key
// and the holders hold the new shares, and their old shares are dead. Writing
// the new M-of-N into the database's catalog record comes after that and can
// fail. It used to turn the completed rekey into an error, so the last holder
// was told their submission failed when it had in fact retired every old
// share. The outcome is now returned and the failure logged.
func TestDatabaseHolders_RekeyOutcomeSurvivesAFailedSchemeRecord(t *testing.T) {
	svc, mgr := newHolderDatabaseService(t)
	ctx := dbAdminCtx("acme")
	holders := []*dbSvcHolder{newDBSvcHolder(t, "alice"), newDBSvcHolder(t, "bob")}
	for _, h := range holders {
		res, err := svc.DatabaseBarrierOfficerRegister(ctx, "vault", &BarrierOfficerRegisterRequest{Username: h.name, Role: seal.RoleCustodian, CSRPEM: h.csr})
		if err != nil {
			t.Fatal(err)
		}
		cert, err := mtls.ParseCertificatePEM(res.CertPEM)
		if err != nil {
			t.Fatal(err)
		}
		h.thumb = mtls.Thumbprint(cert.Raw)
	}
	if _, err := svc.DatabaseBarrierShamirInitialize(ctx, "vault", ""); err != nil {
		t.Fatal(err)
	}
	for _, h := range holders {
		ch, err := svc.DatabaseBarrierShareClaimBegin(ctx, "vault", h.name, h.thumb)
		if err != nil {
			t.Fatal(err)
		}
		nonce, err := hex.DecodeString(ch.NonceHex)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := ceremony.SignShareClaim(h.key, ceremony.DatabaseClaimLabel("vault"), h.name, nonce)
		if err != nil {
			t.Fatal(err)
		}
		res, err := svc.DatabaseBarrierShareClaimComplete(ctx, "vault", h.name, ch.NonceHex, sig, h.thumb)
		if err != nil {
			t.Fatal(err)
		}
		h.envelope = res.Envelope
	}
	if _, err := svc.DatabaseBarrierRekeyStart(ctx, "vault", 2, ""); err != nil {
		t.Fatal(err)
	}

	// The catalog record cannot be written: the catalog refuses every Put.
	mgr.SetCatalog(putRefusingCatalog{Catalog: databasetest.Catalog(mgr.DataDir())})

	if _, err := submitDBSvc(t, svc, ctx, seal.OpRekey, holders[0]); err != nil {
		t.Fatal(err)
	}
	out, err := submitDBSvc(t, svc, ctx, seal.OpRekey, holders[1])
	if err != nil {
		t.Fatalf("the quorum's last submission = %v; the rekey completed and must be reported", err)
	}
	if !out.Complete || out.Rekey == nil || out.Rekey.TotalShares != 2 {
		t.Fatalf("rekey outcome = %+v", out)
	}
}

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// systemHolderCtx is a context authenticated as a share holder whose
// identity is in the system tenant -- a holder of a system-tenant database,
// say, who reaches the identity-gated holder routes.
func systemHolderCtx() context.Context {
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{
		Subject:  "sys-holder",
		TenantID: tenantid.System,
		Metadata: map[string]string{auth.HolderProfileMetadataKey: holderprofile.SecurityOfficer},
	})
	return tenant.WithTenantID(ctx, tenantid.System)
}

// TestAuthorizeDatabaseTenant_SystemShareHolderIsNotLifted: a share holder
// whose identity is in the system tenant is confined to the system tenant's
// own databases, as every system-tenant caller is. The holder routes are
// identity-gated, so before this they let such a holder probe every tenant's
// database names: another tenant's database answered with a holder or round
// refusal, a missing one with NotFound. Another tenant's database now answers
// NotFound, exactly as a missing one does.
func TestAuthorizeDatabaseTenant_SystemShareHolderIsNotLifted(t *testing.T) {
	svc, _ := newHolderDatabaseService(t)
	holder := systemHolderCtx()

	var notFound *database.NotFoundError
	_, err := svc.DatabaseBarrierQuorumBegin(holder, "vault", &QuorumBeginRequest{Op: seal.OpUnseal, Username: "alice"})
	if !errors.As(err, &notFound) {
		t.Fatalf("a system-tenant holder's quorum begin on acme's database = %v, want NotFoundError", err)
	}
	_, missing := svc.DatabaseBarrierQuorumBegin(holder, "no-such-db", &QuorumBeginRequest{Op: seal.OpUnseal, Username: "alice"})
	if !errors.As(missing, &notFound) {
		t.Fatalf("existing %v and missing %v must be indistinguishable", err, missing)
	}
	if _, err := svc.DatabaseBarrierShareClaimBegin(holder, "vault", "alice", "aa"); !errors.As(err, &notFound) {
		t.Fatalf("a system-tenant holder's claim on acme's database = %v, want NotFoundError", err)
	}

	// The system tenant's administrator is confined the same way: there is
	// no cross-tenant database access.
	if _, err := svc.DatabaseBarrierOfficerList(dbAdminCtx(tenantid.System), "vault"); !errors.As(err, &notFound) {
		t.Fatalf("the system administrator listing acme's holders = %v, want NotFoundError", err)
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// clearFailsAfterSealer clears the first ok seal records and fails every
// later Clear with err.
type clearFailsAfterSealer struct {
	*clustersealtest.Sealer
	ok    int32
	calls *atomic.Int32
	err   error
}

func (s clearFailsAfterSealer) Clear(ctx context.Context, b clusterseal.Barrier, p clusterseal.Principal) (clusterseal.Record, error) {
	if s.calls.Add(1) > s.ok {
		return clusterseal.Record{}, s.err
	}
	return s.Sealer.Clear(ctx, b, p)
}

// A create that fails clearing its predecessor's seal record is rolled back
// by its own tenant and name: another tenant's open database of the same
// name does not make the rollback ambiguous, and is left alone.
func TestCreateForTenant_PredecessorSealFails_RollsBackTheTenantsOwnDatabase(t *testing.T) {
	mgr := databasetest.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	clearErr := errors.New("seal record clear refused")
	svc := NewDatabaseService(mgr, WithDatabaseClusterSealer(clearFailsAfterSealer{
		Sealer: clustersealtest.New(true), ok: 1, calls: new(atomic.Int32), err: clearErr,
	}))

	if _, err := svc.CreateForTenant(tenantCtx("acme"), testDBConfig("orders")); err != nil {
		t.Fatalf("CreateForTenant(acme) = %v", err)
	}
	if _, err := svc.CreateForTenant(tenantCtx("beta"), testDBConfig("orders")); !errors.Is(err, clearErr) {
		t.Fatalf("CreateForTenant(beta) = %v, want the seal clear failure", err)
	}
	if _, ok := mgr.Local("orders", "beta"); ok {
		t.Fatal("beta's failed create is still open, want it rolled back")
	}
	if _, ok := mgr.Local("orders", "acme"); !ok {
		t.Fatal("acme's database was dropped by beta's rollback")
	}
	if _, recorded, err := mgr.RecordedIncarnation(context.Background(), "beta", "orders"); err != nil || recorded {
		t.Fatal("beta's failed create is still recorded, want it rolled back")
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TestDatabaseService_DropLeavesACallerChosenDataDirInPlace drops a barrier
// database whose data directory the caller chose. Dropping reclaims only what
// qrdb created under its own data root; the caller's directory, and a file the
// caller put in it, are left in place, as PostgreSQL's DROP TABLESPACE leaves
// the tablespace's directory.
func TestDatabaseService_DropLeavesACallerChosenDataDirInPlace(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)
	ctx := context.Background()

	callerDir := filepath.Join(t.TempDir(), "caller-chosen")
	if err := os.MkdirAll(callerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(callerDir, "caller-owned.txt")
	want := []byte("the caller's own file")
	if err := os.WriteFile(sentinel, want, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := testDBConfig("drop-dir-db")
	cfg.DataDir = callerDir
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := svc.CreateWithCredentials(ctx, cfg, seal.MustCredentials(ctx, []byte("s3cret"))); err != nil {
		t.Fatalf("CreateWithCredentials() error = %v", err)
	}

	if err := svc.Drop(ctx, "drop-dir-db"); err != nil {
		t.Fatalf("Drop() error = %v", err)
	}

	info, err := os.Stat(callerDir)
	if err != nil {
		t.Fatalf("caller-chosen data dir after Drop(): %v; want it left in place", err)
	}
	if !info.IsDir() {
		t.Fatalf("caller-chosen data dir after Drop() is not a directory")
	}
	got, err := os.ReadFile(sentinel)
	if err != nil {
		t.Fatalf("caller's file after Drop(): %v; want it left in place", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("caller's file after Drop() = %q, want %q", got, want)
	}
	if _, err := svc.Get("drop-dir-db"); err == nil {
		t.Fatal("Get() after Drop() = nil error, want the database gone")
	}
}

// TestDropForTenant_RecreateAfterFailedPlacementDeleteResolvesTheNewDatabase
// is #1517 Codex finding 2: a dedicated-raft drop whose placement delete
// fails leaves the fenced entry behind, and a create under the same name
// stores a second entry under a new database id. Every name lookup -- the
// scale path among them -- must resolve the re-created database, never the
// fenced one, whichever id the placement scan meets first.
func TestDropForTenant_RecreateAfterFailedPlacementDeleteResolvesTheNewDatabase(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
	svc, store, kv := newFlakyPlacementDatabaseService(t, raftTenant(t), f, healthyNodes("n1"))
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := testDBConfig("orders")
	cfg.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	old, err := store.GetByName(ctx, "rt", "orders")
	if err != nil {
		t.Fatalf("GetByName before the drop: %v", err)
	}

	kv.failNextDelete = true
	if err := svc.DropForTenant(ctx, "orders"); err == nil {
		t.Fatal("DropForTenant with a failing placement delete = nil error, want the delete failure")
	}
	fenced, err := store.Get(ctx, "rt", old.DatabaseID)
	if err != nil || !fenced.Dropping {
		t.Fatalf("fenced entry after the failed delete = %+v, %v; want it present with Dropping set", fenced, err)
	}

	recfg := testDBConfig("orders")
	recfg.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, recfg); err != nil {
		t.Fatalf("re-create under the same name: %v", err)
	}
	got, err := store.GetByName(ctx, "rt", "orders")
	if err != nil {
		t.Fatalf("GetByName after the re-create: %v", err)
	}
	if got.DatabaseID == old.DatabaseID || got.Dropping {
		t.Fatalf("GetByName resolved id %s dropping=%v; want the re-created database, not the fenced %s", got.DatabaseID, got.Dropping, old.DatabaseID)
	}

	// The scale path resolves the database by name: it must reach the live
	// entry, not refuse with the fenced entry's DroppingError.
	if _, err := svc.ScaleForTenant(ctx, "orders", 1); err != nil {
		var dropping *database.DroppingError
		if errors.As(err, &dropping) {
			t.Fatalf("ScaleForTenant resolved the fenced placement: %v", err)
		}
		t.Fatalf("ScaleForTenant: %v", err)
	}
}
