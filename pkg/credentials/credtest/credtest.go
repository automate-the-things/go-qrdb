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

// Package credtest is the conformance suite every credential backend
// passes: versions, rotation and the rotation claim behave on it as they do
// on the built-in local backend, and every version records and returns the
// backend's custody class. A backend's own tests call Run with a Target
// that builds credential services over the backend.
package credtest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// Target is the backend under test.
type Target struct {
	// Backend is the descriptor the backend declares; every service Open
	// returns must report it.
	Backend credentials.BackendDescriptor

	// Open returns at least two barrier-strategy credential services of the
	// tenant tenant (credentials.WithTenant) that keep their records in one
	// deployment of the backend, as the nodes of one cluster see it, each
	// with source as its rotation value source. Run calls it once for each
	// of two tenants, on the same deployment: the backend keeps each
	// tenant's records apart. Every subtest uses its own credential names.
	Open func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService
}

// Run runs the conformance suite against target, on two tenants.
func Run(t *testing.T, target Target) {
	t.Helper()
	if target.Open == nil {
		t.Fatal("credtest: Target.Open is nil")
	}
	var drawn sync.Map // name -> *atomic.Int32
	source := func(_ context.Context, name, _ string) (*secure.Buffer, error) {
		n, _ := drawn.LoadOrStore(name, new(atomic.Int32))
		c, ok := n.(*atomic.Int32)
		if !ok {
			return nil, errors.New("credtest: draw counter for " + name + " is not an *atomic.Int32")
		}
		c.Add(1)
		return secure.NewBufferFromBytes([]byte(name + "-rotated"))
	}
	open := func(tenant string) []*credentials.CredentialService {
		nodes := target.Open(t, tenant, source)
		if len(nodes) < 2 {
			t.Fatalf("credtest: Open returned %d services for tenant %s, want at least 2", len(nodes), tenant)
		}
		return nodes
	}
	nodes := open(TenantA)
	other := open(TenantB)
	draws := func(name string) int32 {
		n, ok := drawn.Load(name)
		if !ok {
			return 0
		}
		c, ok := n.(*atomic.Int32)
		if !ok {
			t.Fatalf("credtest: draw counter for %s is not an *atomic.Int32", name)
		}
		return c.Load()
	}

	t.Run("descriptor", func(t *testing.T) { testDescriptor(t, target.Backend, nodes) })
	t.Run("versions", func(t *testing.T) { testVersions(t, target.Backend, nodes) })
	t.Run("rotation without grace", func(t *testing.T) { testRotationNoGrace(t, target.Backend, nodes) })
	t.Run("delete removes every version", func(t *testing.T) { testDelete(t, nodes) })
	t.Run("rotation claim", func(t *testing.T) { testRotationClaim(t, target.Backend, nodes, draws) })
	t.Run("release on evidence", func(t *testing.T) {
		t.Run("create and policy", func(t *testing.T) { testReleaseOnEvidence(t, target.Backend, nodes) })
		t.Run("move", func(t *testing.T) { testReleaseOnEvidenceMove(t, target.Backend, nodes) })
	})
	t.Run("tenants stay apart", func(t *testing.T) { testTenants(t, target.Backend, nodes, other) })
}

// The tenants Run opens services for: every subtest but the tenant one runs
// on TenantA.
const (
	TenantA = "credtest-tenant-a"
	TenantB = "credtest-tenant-b"
)

// testTenants proves the backend keeps each tenant's records apart: a
// credential one tenant stores is not visible to another storing the same
// name, while every node of one tenant reads its own tenant's value.
func testTenants(t *testing.T, want credentials.BackendDescriptor, tenantA, tenantB []*credentials.CredentialService) {
	ctx := context.Background()
	const name = "credtest-tenants"
	mustStore(t, tenantA[0], name, "tenant-a")
	for i, n := range tenantB {
		if _, err := n.ReadCredential(ctx, name, 0); !errors.Is(err, credentials.ErrCredentialNotFound) {
			t.Errorf("node %d of another tenant reads the credential: %v, want ErrCredentialNotFound", i, err)
		}
	}
	mustStore(t, tenantB[0], name, "tenant-b")
	for _, n := range tenantA {
		expectRead(t, n, name, 0, "tenant-a", 1, want)
	}
	for _, n := range tenantB {
		expectRead(t, n, name, 0, "tenant-b", 1, want)
	}
}

// testReleaseOnEvidence proves the release-on-evidence rule: a backend
// whose custody class is not platform (provider-plaintext or
// provider-envelope) refuses such a policy with
// *credentials.ReleaseOnEvidenceCustodyError, on create (nothing is
// written) and when it is added to an existing credential (the credential
// keeps no policy); a platform backend keeps the policy, visible from every
// node.
func testReleaseOnEvidence(t *testing.T, want credentials.BackendDescriptor, nodes []*credentials.CredentialService) {
	ctx := context.Background()
	policy := credentials.ReleasePolicy{Evidence: []string{"attestation"}}
	const created, added = "credtest-release-create", "credtest-release-add"
	createErr := nodes[0].CreateCredential(ctx, created, []byte("v1"), credentials.CreateOptions{Release: &policy})
	mustStore(t, nodes[0], added, "v1")
	addErr := nodes[0].SetReleasePolicy(ctx, added, policy)

	if want.Custody != credentials.CustodyPlatform {
		for what, err := range map[string]error{"create": createErr, "add": addErr} {
			var refused *credentials.ReleaseOnEvidenceCustodyError
			if !errors.As(err, &refused) || !errors.Is(err, credentials.ErrReleaseOnEvidenceCustody) {
				t.Fatalf("%s of a release-on-evidence policy: %v, want *ReleaseOnEvidenceCustodyError", what, err)
			}
			if refused.Backend != want.Name || refused.Custody != want.Custody {
				t.Errorf("%s refusal names backend %q custody %q, want %q %q", what, refused.Backend, refused.Custody, want.Name, want.Custody)
			}
		}
		for i, n := range nodes {
			if _, err := n.ReadCredential(ctx, created, 0); !errors.Is(err, credentials.ErrCredentialNotFound) {
				t.Errorf("node %d read of the refused create: %v, want ErrCredentialNotFound", i, err)
			}
			got, err := n.ReleasePolicyOf(ctx, added)
			if err != nil || got.OnEvidence() {
				t.Errorf("node %d policy after the refused add: %+v, %v, want none", i, got, err)
			}
		}
		return
	}
	if createErr != nil || addErr != nil {
		t.Fatalf("release-on-evidence policy on a %s backend: create %v, add %v", want.Custody, createErr, addErr)
	}
	for i, n := range nodes {
		for _, name := range []string{created, added} {
			got, err := n.ReleasePolicyOf(ctx, name)
			if err != nil || !slices.Equal(got.Evidence, policy.Evidence) {
				t.Errorf("node %d policy of %s: %+v, %v, want %+v", i, name, got, err, policy)
			}
		}
	}
	expectRead(t, nodes[1], created, 0, "v1", 1, want)
}

// MoveSourceBackend is the backend the suite moves credentials from: a
// platform-custody backend that keeps the records in the store the service
// binds, as local does, under its own name, so a move into any backend
// under test, local included, is a move between two backends. Run registers
// it on first use.
const MoveSourceBackend = "credtest-move-source"

var registerMoveSource = sync.OnceValue(func() error {
	return credentials.RegisterBackend(MoveSourceBackend, func(map[string]string) (credentials.Backend, error) {
		return moveSource{}, nil
	})
})

type moveSource struct{}

func (moveSource) Descriptor() credentials.BackendDescriptor {
	return credentials.BackendDescriptor{Name: MoveSourceBackend, Provider: "credtest", Custody: credentials.CustodyPlatform}
}

func (moveSource) Open(_ string, local credentials.Store) (credentials.Store, error) {
	return local, nil
}

// openMoveSource returns a barrier-strategy service of tenant on
// MoveSourceBackend over a fresh in-memory store.
func openMoveSource(t *testing.T, tenant string) *credentials.CredentialService {
	t.Helper()
	if err := registerMoveSource(); err != nil {
		t.Fatalf("credtest: register the move source backend: %v", err)
	}
	st, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatalf("credtest: move source store: %v", err)
	}
	svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier, Backend: MoveSourceBackend},
		st, slog.New(slog.DiscardHandler), credentials.WithTenant(tenant))
	if err != nil {
		t.Fatalf("credtest: move source service: %v", err)
	}
	return svc
}

// testReleaseOnEvidenceMove proves the release-on-evidence rule on a move:
// a release-on-evidence credential moved from a platform backend into a
// backend whose custody class is not platform is refused with
// *credentials.ReleaseOnEvidenceCustodyError, and nothing moves (the
// source keeps the value and the policy, no node of the target reads it);
// a platform backend takes it, value and policy, and the source keeps no
// copy.
func testReleaseOnEvidenceMove(t *testing.T, want credentials.BackendDescriptor, nodes []*credentials.CredentialService) {
	ctx := context.Background()
	policy := credentials.ReleasePolicy{Evidence: []string{"attestation"}}
	const name = "credtest-release-move"
	src := openMoveSource(t, TenantA)
	if err := src.CreateCredential(ctx, name, []byte("v1"), credentials.CreateOptions{Release: &policy}); err != nil {
		t.Fatalf("create the release-on-evidence credential in the move source: %v", err)
	}
	moveErr := src.MoveCredential(ctx, name, nodes[0])

	if want.Custody != credentials.CustodyPlatform {
		var refused *credentials.ReleaseOnEvidenceCustodyError
		if !errors.As(moveErr, &refused) || !errors.Is(moveErr, credentials.ErrReleaseOnEvidenceCustody) {
			t.Fatalf("move of a release-on-evidence credential: %v, want *ReleaseOnEvidenceCustodyError", moveErr)
		}
		if refused.Backend != want.Name || refused.Custody != want.Custody {
			t.Errorf("move refusal names backend %q custody %q, want %q %q", refused.Backend, refused.Custody, want.Name, want.Custody)
		}
		for i, n := range nodes {
			if _, err := n.ReadCredential(ctx, name, 0); !errors.Is(err, credentials.ErrCredentialNotFound) {
				t.Errorf("node %d read after the refused move: %v, want ErrCredentialNotFound", i, err)
			}
		}
		expectRead(t, src, name, 0, "v1", 1, src.Backend())
		if got, err := src.ReleasePolicyOf(ctx, name); err != nil || !slices.Equal(got.Evidence, policy.Evidence) {
			t.Errorf("source policy after the refused move: %+v, %v, want %+v", got, err, policy)
		}
		return
	}
	if moveErr != nil {
		t.Fatalf("move of a release-on-evidence credential into a %s backend: %v", want.Custody, moveErr)
	}
	if _, err := src.ReadCredential(ctx, name, 0); !errors.Is(err, credentials.ErrCredentialNotFound) {
		t.Errorf("source read after the move: %v, want ErrCredentialNotFound", err)
	}
	for i, n := range nodes {
		expectRead(t, n, name, 0, "v1", 1, want)
		if got, err := n.ReleasePolicyOf(ctx, name); err != nil || !slices.Equal(got.Evidence, policy.Evidence) {
			t.Errorf("node %d policy after the move: %+v, %v, want %+v", i, got, err, policy)
		}
	}
}

func testDescriptor(t *testing.T, want credentials.BackendDescriptor, nodes []*credentials.CredentialService) {
	if !want.Custody.Valid() {
		t.Fatalf("declared custody class %q is not one of the three", want.Custody)
	}
	for i, n := range nodes {
		if got := n.Backend(); got != want {
			t.Errorf("node %d reports backend %+v, want %+v", i, got, want)
		}
	}
}

func testVersions(t *testing.T, want credentials.BackendDescriptor, nodes []*credentials.CredentialService) {
	ctx := context.Background()
	const name = "credtest-versions"
	mustStore(t, nodes[0], name, "v1")
	expectRead(t, nodes[1], name, 0, "v1", 1, want)

	res, err := nodes[1].RotateCredential(ctx, name, credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	if err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if res.PreviousVersion != 1 || res.NewVersion != 2 {
		t.Fatalf("rotate reported %d -> %d, want 1 -> 2", res.PreviousVersion, res.NewVersion)
	}
	for i, n := range nodes {
		expectRead(t, n, name, 0, "v2", 2, want)
		expectRead(t, n, name, 2, "v2", 2, want)
		expectRead(t, n, name, 1, "v1", 1, want)
		versions, err := n.ListCredentialVersions(ctx, name)
		if err != nil {
			t.Fatalf("node %d list versions: %v", i, err)
		}
		if len(versions) != 2 {
			t.Fatalf("node %d lists %d versions, want 2: %+v", i, len(versions), versions)
		}
		for _, v := range versions {
			if v.Custody != want.Custody {
				t.Errorf("node %d version %d custody %q, want %q", i, v.Version, v.Custody, want.Custody)
			}
			if v.IsCurrent != (v.Version == 2) {
				t.Errorf("node %d version %d current=%v", i, v.Version, v.IsCurrent)
			}
		}
	}
	// A plain store raises the version and keeps no copy of the value it
	// replaces, so version 2 never names two values; the version a rotation
	// kept stays readable.
	mustStore(t, nodes[0], name, "v3")
	for i, n := range nodes {
		expectRead(t, n, name, 0, "v3", 3, want)
		expectRead(t, n, name, 3, "v3", 3, want)
		expectRead(t, n, name, 1, "v1", 1, want)
		if _, err := n.ReadCredential(ctx, name, 2); !errors.Is(err, credentials.ErrVersionNotFound) {
			t.Errorf("node %d read of the version a store replaced: %v, want ErrVersionNotFound", i, err)
		}
		versions, err := n.ListCredentialVersions(ctx, name)
		if err != nil {
			t.Fatalf("node %d list versions after the store: %v", i, err)
		}
		got := make([]uint64, 0, len(versions))
		for _, v := range versions {
			got = append(got, v.Version)
			if v.IsCurrent != (v.Version == 3) {
				t.Errorf("node %d version %d current=%v after the store", i, v.Version, v.IsCurrent)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, []uint64{1, 3}) {
			t.Fatalf("node %d lists versions %v after the store, want [1 3]", i, got)
		}
	}
	_, err = nodes[0].ReadCredential(ctx, name, 4)
	if !errors.Is(err, credentials.ErrVersionNotFound) {
		t.Errorf("read of a version never written: %v, want ErrVersionNotFound", err)
	}
	names, err := nodes[1].ListCredentials(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if !slices.Contains(names, name) {
		t.Errorf("list %v does not name %q", names, name)
	}
}

func testRotationNoGrace(t *testing.T, want credentials.BackendDescriptor, nodes []*credentials.CredentialService) {
	ctx := context.Background()
	const name = "credtest-nograce"
	mustStore(t, nodes[0], name, "v1")
	if _, err := nodes[0].RotateCredential(ctx, name, credentials.RotateOptions{NewValue: []byte("v2")}); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	expectRead(t, nodes[1], name, 0, "v2", 2, want)
	if _, err := nodes[1].ReadCredential(ctx, name, 1); err == nil {
		t.Error("a version rotated out with no grace period is still readable")
	}
	versions, err := nodes[1].ListCredentialVersions(ctx, name)
	if err != nil {
		t.Fatalf("list versions: %v", err)
	}
	if len(versions) != 1 || versions[0].Version != 2 {
		t.Errorf("versions after a rotation with no grace: %+v, want only 2", versions)
	}
}

func testDelete(t *testing.T, nodes []*credentials.CredentialService) {
	ctx := context.Background()
	const name = "credtest-delete"
	mustStore(t, nodes[0], name, "v1")
	if _, err := nodes[0].RotateCredential(ctx, name, credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if err := nodes[1].DeleteCredential(ctx, name); err != nil {
		t.Fatalf("delete: %v", err)
	}
	for i, n := range nodes {
		for _, v := range []uint64{0, 1, 2} {
			_, err := n.ReadCredential(ctx, name, v)
			switch {
			case v == 0 && !errors.Is(err, credentials.ErrCredentialNotFound):
				t.Errorf("node %d read of the current version after delete: %v, want ErrCredentialNotFound", i, err)
			case v != 0 && !errors.Is(err, credentials.ErrCredentialNotFound) && !errors.Is(err, credentials.ErrVersionNotFound):
				t.Errorf("node %d read of version %d after delete: %v, want ErrCredentialNotFound or ErrVersionNotFound", i, v, err)
			}
		}
		names, err := n.ListCredentials(ctx)
		if err != nil {
			t.Fatalf("node %d list: %v", i, err)
		}
		if slices.Contains(names, name) {
			t.Errorf("node %d still lists %q", i, name)
		}
	}
}

func testRotationClaim(t *testing.T, want credentials.BackendDescriptor, nodes []*credentials.CredentialService, draws func(string) int32) {
	ctx := context.Background()
	const name = "credtest-due"
	mustStore(t, nodes[0], name, "v1")
	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}
	if err := nodes[0].SetRotationPolicy(ctx, name, policy); err != nil {
		t.Fatalf("set policy: %v", err)
	}
	got, err := nodes[1].RotationPolicy(ctx, name)
	if err != nil {
		t.Fatalf("read policy on a peer: %v", err)
	}
	if got != policy {
		t.Fatalf("peer reads policy %+v, want %+v", got, policy)
	}

	due := time.Now().Add(2 * time.Hour)
	var rotated atomic.Int32
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Go(func() {
			k, err := n.RotateDue(ctx, due)
			if err != nil {
				t.Errorf("node %d RotateDue: %v", i, err)
			}
			rotated.Add(int32(k))
		})
	}
	wg.Wait()
	if r := rotated.Load(); r != 1 {
		t.Errorf("%d nodes rotated the due credential, want exactly 1", r)
	}
	if d := draws(name); d != 1 {
		t.Errorf("the rotation value was drawn %d times, want once", d)
	}
	for _, n := range nodes {
		expectRead(t, n, name, 0, name+"-rotated", 2, want)
	}

	// A second due pass rotates again, to version 3, and trims the
	// history to the policy's RetainVersions: version 2 is retained and
	// version 1 is removed.
	later := due.Add(2 * time.Hour)
	k, err := nodes[1].RotateDue(ctx, later)
	if err != nil {
		t.Fatalf("second RotateDue: %v", err)
	}
	if k != 1 {
		t.Errorf("the second due pass rotated %d credentials, want 1", k)
	}
	if d := draws(name); d != 2 {
		t.Errorf("the rotation value was drawn %d times after two passes, want twice", d)
	}
	for _, n := range nodes {
		expectRead(t, n, name, 0, name+"-rotated", 3, want)
		expectRead(t, n, name, 2, name+"-rotated", 2, want)
		if _, err := n.ReadCredential(ctx, name, 1); err == nil {
			t.Errorf("version 1 is still readable after the trim")
		}
	}
	versions, err := nodes[0].ListCredentialVersions(ctx, name)
	if err != nil {
		t.Fatalf("list versions: %v", err)
	}
	if len(versions) != policy.RetainVersions {
		t.Errorf("versions after two scheduled rotations: %+v, want %d retained", versions, policy.RetainVersions)
	}
	seen := map[uint64]bool{}
	for _, v := range versions {
		seen[v.Version] = true
		if v.Custody != want.Custody {
			t.Errorf("version %d custody %q, want %q", v.Version, v.Custody, want.Custody)
		}
		if v.IsCurrent != (v.Version == 3) {
			t.Errorf("version %d IsCurrent = %v, want it current only at 3", v.Version, v.IsCurrent)
		}
	}
	if !seen[3] || !seen[2] || seen[1] {
		t.Errorf("versions after two scheduled rotations: %+v, want 3 and 2, not 1", versions)
	}
}

func mustStore(t *testing.T, svc *credentials.CredentialService, name, value string) {
	t.Helper()
	if err := svc.StoreCredential(context.Background(), name, []byte(value)); err != nil {
		t.Fatalf("store %q: %v", name, err)
	}
}

// expectRead reads version (0 is current) of name on svc and checks its
// value, the version reported, the backend and the custody class.
func expectRead(t *testing.T, svc *credentials.CredentialService, name string, version uint64, value string, wantVersion uint64, want credentials.BackendDescriptor) {
	t.Helper()
	read, err := svc.ReadCredential(context.Background(), name, version)
	if err != nil {
		t.Fatalf("read %q version %d: %v", name, version, err)
	}
	defer read.Value.Destroy()
	// The protected bytes stay bytes: compare them in place, inside
	// WithBytes, and never copy them out into a string, which cannot be
	// wiped. The test fixture value is not secret, so the failure message
	// names it and the length read, never the bytes themselves.
	var match bool
	var gotLen int
	if err := read.Value.WithBytes(func(b []byte) error {
		gotLen = len(b)
		match = bytes.Equal(b, []byte(value))
		return nil
	}); err != nil {
		t.Fatalf("open read %q version %d: %v", name, version, err)
	}
	if !match {
		t.Errorf("read %q version %d = %d bytes not equal to the stored value, want %q", name, version, gotLen, value)
	}
	if read.Version != wantVersion {
		t.Errorf("read %q version %d reports version %d, want %d", name, version, read.Version, wantVersion)
	}
	if read.Backend != want {
		t.Errorf("read %q reports backend %+v, want %+v", name, read.Backend, want)
	}
	if read.Custody != want.Custody {
		t.Errorf("read %q version %d custody %q, want %q", name, version, read.Custody, want.Custody)
	}
}
