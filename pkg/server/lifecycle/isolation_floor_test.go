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

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeFloorService is a tenant service holding only the floor, whose writes
// fail with setErrs in turn before they succeed.
type fakeFloorService struct {
	tenant.TenantServicer

	mu      sync.Mutex
	floor   tenant.ClusterIsolationPolicy
	setErrs []error
	sets    int
	// raceTo, when set, is the value a refused write leaves behind, standing
	// in for another node's concurrent write.
	raceTo tenant.ClusterIsolationPolicy
}

func (f *fakeFloorService) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.floor, nil
}

func (f *fakeFloorService) SetClusterIsolationPolicy(_ context.Context, next tenant.ClusterIsolationPolicy) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sets++
	if len(f.setErrs) > 0 {
		err := f.setErrs[0]
		f.setErrs = f.setErrs[1:]
		if f.raceTo != "" {
			f.floor = f.raceTo
		}
		return err
	}
	f.floor = next
	return nil
}

func (f *fakeFloorService) state() (tenant.ClusterIsolationPolicy, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.floor, f.sets
}

// fastFloorRetries shortens the retry interval for one test.
func fastFloorRetries(t *testing.T) {
	t.Helper()
	oldRetry := isolationFloorRetry
	isolationFloorRetry = time.Millisecond
	t.Cleanup(func() { isolationFloorRetry = oldRetry })
}

// realFloorService is the KV tenant service over an in-memory store, with
// the store returned so a test can plant a floor value directly. The store
// fences a batch on its keys, as a tightening to strict requires.
func realFloorService(t *testing.T) (tenant.TenantServicer, *kvstore.MemoryKVStore) {
	t.Helper()
	store := kvstoretest.NewGuardedMemoryStore()
	svc, err := tenant.NewKVTenantService(store, slog.Default())
	require.NoError(t, err)
	return svc, store.MemoryKVStore
}

func TestEnsureIsolationFloor_SetsConfiguredFloor(t *testing.T) {
	fastFloorRetries(t)
	svc := &fakeFloorService{setErrs: []error{errors.New("not leader")}}

	require.NoError(t, EnsureIsolationFloor(context.Background(), svc, "strict", false, time.Second))

	floor, sets := svc.state()
	if floor != tenant.ClusterIsolationPolicyStrict {
		t.Fatalf("floor = %q, want strict", floor)
	}
	if sets != 2 {
		t.Fatalf("set attempts = %d, want 2 (a transient failure is retried)", sets)
	}
}

func TestEnsureIsolationFloor_EmptyIsNoOp(t *testing.T) {
	svc := &fakeFloorService{floor: tenant.ClusterIsolationPolicyOperatorAccess}
	require.NoError(t, EnsureIsolationFloor(context.Background(), svc, "", false, time.Second))
	if floor, sets := svc.state(); sets != 0 || floor != tenant.ClusterIsolationPolicyOperatorAccess {
		t.Fatalf("an unset configuration touched the floor: floor=%q sets=%d", floor, sets)
	}
}

func TestEnsureIsolationFloor_ServiceWithoutFloorIsIgnored(t *testing.T) {
	// A tenant service that cannot set the floor is logged and skipped.
	require.NoError(t, EnsureIsolationFloor(context.Background(), struct{}{}, "strict", false, time.Second))
}

func TestEnsureIsolationFloor_RaceWonByAnotherNodeSucceeds(t *testing.T) {
	fastFloorRetries(t)
	svc := &fakeFloorService{
		setErrs: []error{&tenant.IsolationPolicyChangeError{From: "strict", To: "strict"}},
		raceTo:  tenant.ClusterIsolationPolicyStrict,
	}
	require.NoError(t, EnsureIsolationFloor(context.Background(), svc, "strict", false, time.Second))
	if _, sets := svc.state(); sets != 1 {
		t.Fatalf("set attempts = %d, want 1 (the floor already holds the value)", sets)
	}
}

func TestEnsureIsolationFloor_RefusalIsFinal(t *testing.T) {
	fastFloorRetries(t)
	svc := &fakeFloorService{
		floor:   tenant.ClusterIsolationPolicyOperatorAccess,
		setErrs: []error{&tenant.InvalidIsolationPolicyError{Value: "strict"}},
	}
	require.NoError(t, EnsureIsolationFloor(context.Background(), svc, "strict", false, time.Second))
	floor, sets := svc.state()
	if sets != 1 {
		t.Fatalf("set attempts = %d, want 1 (a refusal is not retried)", sets)
	}
	if floor != tenant.ClusterIsolationPolicyOperatorAccess {
		t.Fatalf("floor = %q, want the stored operator-access to stand", floor)
	}
}

func TestEnsureIsolationFloor_ContinuesInBackground(t *testing.T) {
	fastFloorRetries(t)
	errs := make([]error, 200)
	for i := range errs {
		errs[i] = errors.New("no quorum")
	}
	svc := &fakeFloorService{setErrs: errs}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	require.NoError(t, EnsureIsolationFloor(ctx, svc, "strict", false, 20*time.Millisecond))

	require.Eventuallyf(t, func() bool {
		floor, _ := svc.state()
		return floor == tenant.ClusterIsolationPolicyStrict
	}, 5*time.Second, 5*time.Millisecond,
		"the floor was not applied in the background after the wait ran out")
}

// lockedBuffer is a log sink safe to read while a goroutine writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestEnsureIsolationFloor_BackgroundRefusalIsLogged(t *testing.T) {
	fastFloorRetries(t)
	logs := &lockedBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	// Transient failures outlast the wait; the write is then refused for
	// good in the background.
	errs := make([]error, 0, 101)
	for range 100 {
		errs = append(errs, errors.New("no quorum"))
	}
	errs = append(errs, &tenant.InvalidIsolationPolicyError{Value: "strict"})
	svc := &fakeFloorService{floor: tenant.ClusterIsolationPolicyOperatorAccess, setErrs: errs}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	require.NoError(t, EnsureIsolationFloor(ctx, svc, "strict", false, 10*time.Millisecond))

	require.Eventually(t, func() bool {
		return strings.Contains(logs.String(), "refused in the background")
	}, 10*time.Second, 5*time.Millisecond, "the background refusal was not logged")
	floor, sets := svc.state()
	require.Equal(t, tenant.ClusterIsolationPolicyOperatorAccess, floor, "the stored floor stands")
	require.Equal(t, 101, sets, "the refusal ended the background retries")
	require.Contains(t, logs.String(), "isolation_policy=strict")
}

func TestIsolationFloorRefused(t *testing.T) {
	change := &tenant.IsolationPolicyChangeError{From: "strict", To: "operator-access"}
	tests := []struct {
		name    string
		err     error
		current tenant.ClusterIsolationPolicy
		want    bool
	}{
		{"loosen past strict", change, tenant.ClusterIsolationPolicyStrict, true},
		{"lost race before strict", change, tenant.ClusterIsolationPolicyOperatorAccess, false},
		{"invalid value", &tenant.InvalidIsolationPolicyError{Value: "x"}, "", true},
		{"transient", errors.New("not leader"), "", false},
		{"feature not active", &feature.NotActiveError{Feature: featuregate.GuardedWrites}, "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isolationFloorRefused(tc.err, tc.current); got != tc.want {
				t.Fatalf("isolationFloorRefused = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestEnsureIsolationFloor_NotActiveIsRetriedThenSucceeds(t *testing.T) {
	fastFloorRetries(t)
	notActive := &feature.NotActiveError{Feature: featuregate.GuardedWrites}
	svc := &fakeFloorService{setErrs: []error{notActive, notActive, notActive}}

	require.NoError(t, EnsureIsolationFloor(context.Background(), svc, "strict", true, 5*time.Second))

	floor, sets := svc.state()
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, floor)
	require.Equal(t, 4, sets, "every NotActiveError is retried")
}

func TestEnsureIsolationFloor_RequiredUnconfirmedReturnsTypedError(t *testing.T) {
	fastFloorRetries(t)
	// A stored floor every write loses to: each refusal is a lost race,
	// never final, so only the bound ends the loop.
	change := &tenant.IsolationPolicyChangeError{
		From: string(tenant.ClusterIsolationPolicyOperatorAccess),
		To:   string(tenant.ClusterIsolationPolicyStrict),
	}
	svc := &fakeFloorService{
		floor:   tenant.ClusterIsolationPolicyOperatorAccess,
		setErrs: slices.Repeat([]error{change}, 1<<20),
	}

	start := time.Now()
	err := EnsureIsolationFloor(context.Background(), svc, "strict", true, 100*time.Millisecond)
	require.Less(t, time.Since(start), 5*time.Second, "the required wait was not bounded")

	var unconfirmed *IsolationFloorUnconfirmedError
	require.ErrorAs(t, err, &unconfirmed)
	require.Equal(t, "strict", unconfirmed.Want)
	require.Equal(t, string(tenant.ClusterIsolationPolicyOperatorAccess), unconfirmed.Current)
	var changeErr *tenant.IsolationPolicyChangeError
	require.ErrorAs(t, err, &changeErr, "the last setter error is the cause")
	require.Contains(t, err.Error(), "strict")

	// A corrupt stored floor is refused by the real service's read: the
	// write is refused for good, and a required floor reports it.
	real, store := realFloorService(t)
	_, err = store.PutIfAbsent(context.Background(), "__sys:cluster/isolation_policy", []byte("bogus"))
	require.NoError(t, err)
	err = EnsureIsolationFloor(context.Background(), real, "strict", true, 100*time.Millisecond)
	require.ErrorAs(t, err, &unconfirmed)
	require.Equal(t, "strict", unconfirmed.Want)
	require.Equal(t, "bogus", unconfirmed.Current)
	var invalid *tenant.InvalidIsolationPolicyError
	require.ErrorAs(t, err, &invalid, "the refused read is the cause")
}

// stallingFloorService fails its first write with first, then holds every
// later write until the caller's context ends.
type stallingFloorService struct {
	*fakeFloorService
	first error
	calls int
}

func (s *stallingFloorService) SetClusterIsolationPolicy(ctx context.Context, _ tenant.ClusterIsolationPolicy) error {
	s.calls++
	if s.calls == 1 {
		return s.first
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestEnsureIsolationFloor_RequiredCauseIsNotTheDeadline(t *testing.T) {
	fastFloorRetries(t)
	first := errors.New("no quorum")
	svc := &stallingFloorService{fakeFloorService: &fakeFloorService{}, first: first}

	err := EnsureIsolationFloor(context.Background(), svc, "strict", true, 50*time.Millisecond)

	var unconfirmed *IsolationFloorUnconfirmedError
	require.ErrorAs(t, err, &unconfirmed)
	require.ErrorIs(t, err, first, "a write cut short by the deadline hid the failure before it")
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.GreaterOrEqual(t, svc.calls, 2, "the second write ran into the deadline")
}

func TestEnsureIsolationFloor_RequiredNeverContinuesInBackground(t *testing.T) {
	fastFloorRetries(t)
	errs := make([]error, 10000)
	for i := range errs {
		errs[i] = errors.New("no quorum")
	}
	svc := &fakeFloorService{setErrs: errs}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := EnsureIsolationFloor(ctx, svc, "strict", true, 20*time.Millisecond)
	var unconfirmed *IsolationFloorUnconfirmedError
	require.ErrorAs(t, err, &unconfirmed)

	_, after := svc.state()
	time.Sleep(100 * time.Millisecond)
	floor, later := svc.state()
	require.Equal(t, after, later, "a write ran after the required call returned")
	require.Equal(t, tenant.ClusterIsolationPolicyUnset, floor)
}

func TestEnsureIsolationFloor_RequiredServiceWithoutFloorIsAnError(t *testing.T) {
	err := EnsureIsolationFloor(context.Background(), struct{}{}, "strict", true, time.Second)
	var unconfirmed *IsolationFloorUnconfirmedError
	require.ErrorAs(t, err, &unconfirmed)
	require.Equal(t, "strict", unconfirmed.Want)
	require.Error(t, unconfirmed.Cause)
}

func TestEnsureIsolationFloor_RequiredSetsTheFloorOnARealService(t *testing.T) {
	svc, _ := realFloorService(t)
	require.NoError(t, EnsureIsolationFloor(context.Background(), svc, "strict", true, time.Second))
	got, err := svc.(tenant.ClusterIsolationPolicyReader).ClusterIsolationPolicy(context.Background())
	require.NoError(t, err)
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, got)
}

func TestResolveIsolationFloor(t *testing.T) {
	tests := []struct {
		configured string
		fips       bool
		want       string
		forced     bool
	}{
		{"", true, "strict", true},
		{"operator-access", true, "strict", true},
		{"strict", true, "strict", true},
		{"", false, "", false},
		{"operator-access", false, "operator-access", false},
		{"strict", false, "strict", false},
	}
	for _, tc := range tests {
		want, forced := ResolveIsolationFloor(tc.configured, tc.fips)
		require.Equal(t, tc.want, want, "configured=%q fips=%v", tc.configured, tc.fips)
		require.Equal(t, tc.forced, forced, "configured=%q fips=%v", tc.configured, tc.fips)
	}
}

func TestIsolationFloorFeatures_AreSupported(t *testing.T) {
	features := IsolationFloorFeatures()
	require.NotEmpty(t, features)
	supported := featuregate.Supported()
	for _, f := range features {
		require.True(t, slices.Contains(supported, f), "%s is not a feature this binary advertises", f)
	}
}

// A node with no host, or a host that negotiates no features, gates nothing:
// the floor setter stays ungated, as the tenant-undo gate does.
func TestIsolationFloorRequired_NilWithoutGatedHost(t *testing.T) {
	if required := isolationFloorRequired(nil); required != nil {
		t.Fatalf("isolationFloorRequired(nil) = %v, want nil", required())
	}
	if required := isolationFloorRequired(&membershipHost{}); required != nil {
		t.Fatalf("isolationFloorRequired(ungated) = %v, want nil", required())
	}
}

// A standalone node is its whole cluster: the gate is wired and always open.
func TestIsolationFloorRequired_OpenOnStandaloneHost(t *testing.T) {
	required := isolationFloorRequired(newStandaloneHost())
	if required == nil {
		t.Fatal("isolationFloorRequired(standalone) = nil, want an always-open check")
	}
	if err := required(); err != nil {
		t.Fatalf("required() on a standalone node = %v, want nil", err)
	}
}

// On a gated host the check names the first feature of
// IsolationFloorFeatures the cluster has not activated; another active
// feature does not stand in for it.
func TestIsolationFloorRequired_NamesTheFirstInactiveFeature(t *testing.T) {
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantUndo: true}}
	var notActive *feature.NotActiveError
	err := isolationFloorRequired(host)()
	require.ErrorAs(t, err, &notActive)
	require.Equal(t, IsolationFloorFeatures()[0], notActive.Feature)
	require.Zero(t, notActive.ShardID, "the floor is judged cluster-wide")
}

func TestIsolationFloorRequired_NilErrorWhenAllActive(t *testing.T) {
	enabled := map[feature.Feature]bool{}
	for _, f := range IsolationFloorFeatures() {
		enabled[f] = true
	}
	require.NoError(t, isolationFloorRequired(gatedHost{enabled: enabled})())
}


// A mixed-version cluster that has activated guarded writes but not strict
// isolation keeps the floor gate closed: the first floor write waits for
// both features.
func TestIsolationFloorRequired_GuardedWritesAloneIsNotEnough(t *testing.T) {
	require.Contains(t, IsolationFloorFeatures(), featuregate.StrictIsolation)
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.GuardedWrites: true}}
	var notActive *feature.NotActiveError
	err := isolationFloorRequired(host)()
	require.ErrorAs(t, err, &notActive)
	require.Equal(t, featuregate.StrictIsolation, notActive.Feature)
}
