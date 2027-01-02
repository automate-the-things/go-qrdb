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

package joinadvertise_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// newTestServices builds a raft-free lease + MVCC service pair over an
// in-memory local engine -- the same recipe
// TestStartLocalLeaseExpiry_DeletesAnExpiredLeasesKeys uses -- so
// Advertiser's write path is exercised against the REAL service
// implementations, not a hand-rolled double standing in for them.
func newTestServices(t *testing.T) (service.LeaseServicer, service.MVCCKVServicer) {
	t.Helper()
	host := newTestHost(t)
	return service.NewLeaseService(host, 1), service.NewMVCCKVService(host, 1)
}

// newAdvertiser is joinadvertise.New with the feature gate's part, as the
// composers in pkg/server and pkg/server/lifecycle hand it over.
func newAdvertiser(leaseSvc service.LeaseServicer, mvcc service.MVCCKVServicer, kv joinadvertise.KVWriter, txn ...service.TransactionServicer) *joinadvertise.Advertiser {
	return joinadvertise.New(leaseSvc, mvcc, kv,
		featuregate.SupportedNames(), featuregate.AdvertisementPrefix,
		featuregate.ActivatedFeatures, featuregate.RecordedFeatures, featuregate.RecordTold, txn...)
}

// systemMembers reads the system shard's members from r, as the composers do.
func systemMembers(r cluster.MembershipReader) func(context.Context) (*memberidentity.Membership, error) {
	return func(ctx context.Context) (*memberidentity.Membership, error) {
		m, err := r.SyncGetShardMembership(ctx, shard.ShardKV)
		return cluster.MembersOf(m), err
	}
}

// newTestHost is the in-memory local engine the services run on.
func newTestHost(t *testing.T) service.Host {
	t.Helper()
	stg, err := lifecycle.NewLocalStorage(database.BackendMemory, t.TempDir(), nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	lr := lease.NewLessor()
	eng, err := lifecycle.NewLocalEngine(database.BackendMemory, stg, nil, lr)
	if err != nil {
		t.Fatalf("NewLocalEngine: %v", err)
	}
	return backend.NewLocalBackend(eng)
}

func TestNew_NilWithoutBothServices(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)

	if newAdvertiser(nil, mvccSvc, nil) != nil {
		t.Error("New(nil, mvccSvc) should be nil")
	}
	if newAdvertiser(leaseSvc, nil, nil) != nil {
		t.Error("New(leaseSvc, nil) should be nil")
	}
	if newAdvertiser(nil, nil, nil) != nil {
		t.Error("New(nil, nil, nil) should be nil")
	}
	if newAdvertiser(nil, mvccSvc, mapKV{}) == nil {
		t.Error("New(nil, mvccSvc, kv) should not be nil")
	}
	if newAdvertiser(leaseSvc, mvccSvc, nil) == nil {
		t.Error("New(leaseSvc, mvccSvc) should not be nil")
	}
	if newAdvertiser(leaseSvc, mvccSvc, mapKV{}) == nil {
		t.Error("New(leaseSvc, mvccSvc, kv) should not be nil")
	}
}

// fixedMembers answers a read of the system shard's membership with m or err,
// and knows no other shard.
type fixedMembers struct {
	m   *quicraft.Membership
	err error
}

func (f fixedMembers) SyncGetShardMembership(_ context.Context, shardID uint64) (*quicraft.Membership, error) {
	if shardID != shard.ShardKV {
		return nil, quicraft.ErrShardNotFound
	}
	return f.m, f.err
}

func TestAdvertiser_SystemMembers(t *testing.T) {
	ctx := context.Background()
	a := newAdvertiser(nil, nil, mapKV{})
	if m, err := a.SystemMembers(ctx); m != nil || err != nil {
		t.Fatalf("SystemMembers without a reader = %v, %v; want none", m, err)
	}
	if m, err := a.WithMembers(systemMembers(fixedMembers{})).SystemMembers(ctx); m != nil || err != nil {
		t.Fatalf("SystemMembers of a reader that knows none = %v, %v; want none", m, err)
	}
	unread := errors.New("no leader")
	if m, err := a.WithMembers(systemMembers(fixedMembers{err: unread})).SystemMembers(ctx); m != nil || !errors.Is(err, unread) {
		t.Fatalf("SystemMembers = %v, %v; want the reader's error", m, err)
	}
	committed := &quicraft.Membership{
		Nodes:             map[uint64]string{1: "one:1"},
		Observers:         map[uint64]string{2: "two:1"},
		Witnesses:         map[uint64]string{3: "three:1"},
		Identities:        map[uint64]string{1: "spki:one"},
		Removed:           map[uint64]struct{}{4: {}},
		RemovedIdentities: map[uint64]string{4: "spki:four"},
	}
	want := &memberidentity.Membership{
		Nodes:             map[uint64]string{1: "one:1"},
		Observers:         map[uint64]string{2: "two:1"},
		Witnesses:         map[uint64]string{3: "three:1"},
		Identities:        map[uint64]string{1: "spki:one"},
		Removed:           map[uint64]struct{}{4: {}},
		RemovedIdentities: map[uint64]string{4: "spki:four"},
	}
	if m, err := a.WithMembers(systemMembers(fixedMembers{m: committed})).SystemMembers(ctx); err != nil || !reflect.DeepEqual(m, want) {
		t.Fatalf("SystemMembers = %+v, %v; want %+v", m, err, want)
	}
}

func TestAdvertiseJoiner_WritesALeaseBackedRecordSupportsReads(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)
	a := newAdvertiser(leaseSvc, mvccSvc, nil)

	ctx := context.Background()
	err := a.AdvertiseJoiner(ctx, 4, "10.0.0.4:63001", featuregate.SupportedNames(), "0.59.0-alpha")
	if err != nil {
		t.Fatalf("AdvertiseJoiner: %v", err)
	}

	kv, err := mvccSvc.GetRevision(ctx, featuregate.AdvertisementPrefix+"4")
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	var member cluster.Member
	if err := json.Unmarshal(kv.Value, &member); err != nil {
		t.Fatalf("unmarshal advertised record: %v", err)
	}
	if member.NodeID != 4 {
		t.Errorf("NodeID = %d, want 4", member.NodeID)
	}
	if member.Address != "10.0.0.4:63001" {
		t.Errorf("Address = %q, want %q", member.Address, "10.0.0.4:63001")
	}
	if member.ReleaseVersion != "0.59.0-alpha" {
		t.Errorf("ReleaseVersion = %q, want the joiner's release %q", member.ReleaseVersion, "0.59.0-alpha")
	}
	for _, f := range featuregate.SupportedNames() {
		found := false
		for _, got := range member.Features {
			if got == f {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Features = %v, want to contain %q", member.Features, f)
		}
	}
}

// TestAdvertiseJoiner_ASecondCallRenews: the record of a node that waits
// outlives the lease of its first advertisement.
func TestAdvertiseJoiner_ASecondCallRenews(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)
	a := newAdvertiser(leaseSvc, mvccSvc, nil)
	ctx := context.Background()
	advertise := func() int64 {
		t.Helper()
		if err := a.AdvertiseJoiner(ctx, 4, "10.0.0.4:63001", nil, ""); err != nil {
			t.Fatalf("AdvertiseJoiner: %v", err)
		}
		kv, err := mvccSvc.GetRevision(ctx, featuregate.AdvertisementPrefix+"4")
		if err != nil {
			t.Fatalf("GetRevision: %v", err)
		}
		return kv.LeaseID
	}
	first, second := advertise(), advertise()
	if first == 0 || second == 0 || first == second {
		t.Fatalf("leases %d and %d, want a new lease for each call", first, second)
	}
	if err := leaseSvc.Revoke(ctx, first); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, err := mvccSvc.GetRevision(ctx, featuregate.AdvertisementPrefix+"4"); err != nil {
		t.Fatalf("the renewed record ended with its first lease: %v", err)
	}
}

func TestAdvertiseJoiner_DropsUnknownFeatureNames(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)
	a := newAdvertiser(leaseSvc, mvccSvc, nil)

	ctx := context.Background()
	claimed := append([]string{"a-feature-this-binary-has-never-heard-of"}, featuregate.SupportedNames()...)
	if err := a.AdvertiseJoiner(ctx, 7, "10.0.0.7:63001", claimed, ""); err != nil {
		t.Fatalf("AdvertiseJoiner: %v", err)
	}

	kv, err := mvccSvc.GetRevision(ctx, featuregate.AdvertisementPrefix+"7")
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	var member cluster.Member
	if err := json.Unmarshal(kv.Value, &member); err != nil {
		t.Fatalf("unmarshal advertised record: %v", err)
	}
	for _, got := range member.Features {
		if got == "a-feature-this-binary-has-never-heard-of" {
			t.Fatalf("Features = %v, must not carry an unknown name onto the wire", member.Features)
		}
	}
}

func TestAdvertiseJoiner_ZeroFeaturesWritesAnEmptyAdvertisement(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)
	a := newAdvertiser(leaseSvc, mvccSvc, nil)

	ctx := context.Background()
	if err := a.AdvertiseJoiner(ctx, 9, "10.0.0.9:63001", nil, ""); err != nil {
		t.Fatalf("AdvertiseJoiner: %v", err)
	}

	kv, err := mvccSvc.GetRevision(ctx, featuregate.AdvertisementPrefix+"9")
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	var member cluster.Member
	if err := json.Unmarshal(kv.Value, &member); err != nil {
		t.Fatalf("unmarshal advertised record: %v", err)
	}
	if len(member.Features) != 0 {
		t.Errorf("Features = %v, want none", member.Features)
	}
}

// mapKV is a KVWriter recording each Put.
type mapKV map[string][]byte

func (m mapKV) Put(_ context.Context, key string, value []byte) error {
	m[key] = value
	return nil
}

func TestAdvertiseJoiner_WritesAnUnleasedRecordWithoutLease(t *testing.T) {
	_, mvccSvc := newTestServices(t)
	kv := mapKV{}
	a := newAdvertiser(nil, mvccSvc, kv)
	if a == nil {
		t.Fatal("New(nil, mvccSvc, kv) = nil, want an unleased Advertiser")
	}
	if err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", featuregate.SupportedNames(), "0.59.0-alpha"); err != nil {
		t.Fatalf("AdvertiseJoiner: %v", err)
	}
	data, ok := kv[featuregate.AdvertisementPrefix+"4"]
	if !ok {
		t.Fatal("no record written under the advertisement prefix")
	}
	var member cluster.Member
	if err := json.Unmarshal(data, &member); err != nil {
		t.Fatalf("unmarshal advertised record: %v", err)
	}
	if member.NodeID != 4 || member.Address != "10.0.0.4:63001" || member.ReleaseVersion != "0.59.0-alpha" {
		t.Errorf("record = %+v, want node 4 at 10.0.0.4:63001 on 0.59.0-alpha", member)
	}
	if len(member.Features) != len(featuregate.SupportedNames()) {
		t.Errorf("Features = %v, want %v", member.Features, featuregate.SupportedNames())
	}
}

// failKV is a KVWriter whose every Put fails with err.
type failKV struct{ err error }

func (f failKV) Put(context.Context, string, []byte) error { return f.err }

func TestAdvertiseJoiner_UnleasedWriteFailure(t *testing.T) {
	sentinel := errors.New("store unavailable")
	a := newAdvertiser(nil, nil, failKV{err: sentinel})
	if a == nil {
		t.Fatal("New(nil, nil, kv) = nil, want an unleased Advertiser")
	}

	err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", featuregate.SupportedNames(), "0.59.0-alpha")
	var writeErr *joinadvertise.WriteError
	if !errors.As(err, &writeErr) {
		t.Fatalf("error = %T (%v), want *joinadvertise.WriteError", err, err)
	}
	if !errors.Is(err, sentinel) {
		t.Errorf("error = %v, want it to wrap the store's error", err)
	}
}

// TestRecordTold_WritesAToldKeyPerActivation: the member's record that a
// joiner was told of each activation lands under featuregate.ToldPrefix;
// nothing activated writes nothing; a failed write is reported.
func TestRecordTold_WritesAToldKeyPerActivation(t *testing.T) {
	kv := mapKV{}
	a := newAdvertiser(nil, nil, kv)
	if err := a.RecordTold(context.Background(), 4, nil); err != nil || len(kv) != 0 {
		t.Fatalf("RecordTold(nothing activated) = %v with %d keys; want nil and none", err, len(kv))
	}
	if err := a.RecordTold(context.Background(), 4, []string{"tenant-undo"}); err != nil {
		t.Fatalf("RecordTold: %v", err)
	}
	if _, ok := kv[featuregate.ToldPrefix+"tenant-undo/4"]; !ok || len(kv) != 1 {
		t.Fatalf("keys = %v; want one told key for tenant-undo/4", kv)
	}

	sentinel := errors.New("store unavailable")
	err := newAdvertiser(nil, nil, failKV{err: sentinel}).RecordTold(context.Background(), 4, []string{"tenant-undo"})
	if !errors.Is(err, sentinel) {
		t.Fatalf("RecordTold on a failing store = %v; want it to wrap the store's error", err)
	}
}

// fakeLeaseServicer wraps a real LeaseServicer but fails every Grant, to
// exercise AdvertiseJoiner's lease-failure path without needing a second
// kind of real backend fault.
type fakeLeaseServicer struct {
	service.LeaseServicer
}

func (f *fakeLeaseServicer) Grant(context.Context, int64) (*lease.Lease, error) {
	return nil, errors.New("lease grant unavailable")
}

func TestAdvertiseJoiner_LeaseGrantFailure(t *testing.T) {
	_, mvccSvc := newTestServices(t)
	a := newAdvertiser(&fakeLeaseServicer{}, mvccSvc, nil)

	err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", nil, "")
	var leaseErr *joinadvertise.LeaseError
	if !errors.As(err, &leaseErr) {
		t.Fatalf("error = %T (%v), want *joinadvertise.LeaseError", err, err)
	}
}

// fakeMVCCServicer wraps a real MVCCKVServicer but fails every PutWithLease,
// to exercise AdvertiseJoiner's write-failure (and lease-revoke-on-failure)
// path.
type fakeMVCCServicer struct {
	service.MVCCKVServicer
}

func (f *fakeMVCCServicer) PutWithLease(context.Context, string, []byte, int64) (*service.KeyValue, error) {
	return nil, errors.New("write unavailable")
}

func TestAdvertiseJoiner_WriteFailureRevokesTheLease(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)
	a := newAdvertiser(leaseSvc, &fakeMVCCServicer{MVCCKVServicer: mvccSvc}, nil)

	err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", nil, "")
	var writeErr *joinadvertise.WriteError
	if !errors.As(err, &writeErr) {
		t.Fatalf("error = %T (%v), want *joinadvertise.WriteError", err, err)
	}

	// The lease this attempt granted must not survive the failed write --
	// confirmed by its absence rather than by capturing the lease ID, since
	// this test only has the real LeaseServicer's own accounting to ask.
	leases, err := leaseSvc.Leases(context.Background())
	if err != nil {
		t.Fatalf("Leases: %v", err)
	}
	if len(leases) != 0 {
		t.Errorf("Leases() = %v, want none (the failed write's lease should have been revoked)", leases)
	}
}

// refusingLeaseServicer fails every Grant with err.
type refusingLeaseServicer struct {
	service.LeaseServicer
	err error
}

func (f *refusingLeaseServicer) Grant(context.Context, int64) (*lease.Lease, error) {
	return nil, f.err
}

// refusingMVCCServicer fails every PutWithLease with err.
type refusingMVCCServicer struct {
	service.MVCCKVServicer
	err error
}

func (f *refusingMVCCServicer) PutWithLease(context.Context, string, []byte, int64) (*service.KeyValue, error) {
	return nil, f.err
}

// assertUnleasedRecord checks kv holds node 4's advertisement.
func assertUnleasedRecord(t *testing.T, kv mapKV) {
	t.Helper()
	data, ok := kv[featuregate.AdvertisementPrefix+"4"]
	if !ok {
		t.Fatal("no unleased record written under the advertisement prefix")
	}
	var member cluster.Member
	if err := json.Unmarshal(data, &member); err != nil {
		t.Fatalf("unmarshal advertised record: %v", err)
	}
	if member.NodeID != 4 || member.Address != "10.0.0.4:63001" || member.ReleaseVersion != "0.59.0-alpha" {
		t.Errorf("record = %+v, want node 4 at 10.0.0.4:63001 on 0.59.0-alpha", member)
	}
}

// TestAdvertiseJoiner_GrantCapabilityRefusalFallsBackToKV: a state machine
// without leases refuses the grant as unsupported; with both services wired
// (as production always wires them) the record is written unleased.
func TestAdvertiseJoiner_GrantCapabilityRefusalFallsBackToKV(t *testing.T) {
	_, mvccSvc := newTestServices(t)
	kv := mapKV{}
	refusal := &service.CapabilityUnsupportedError{Message: "lease: not supported by this state machine"}
	a := newAdvertiser(&refusingLeaseServicer{err: refusal}, mvccSvc, kv)

	if err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", nil, "0.59.0-alpha"); err != nil {
		t.Fatalf("AdvertiseJoiner: %v, want the unleased fallback to succeed", err)
	}
	assertUnleasedRecord(t, kv)
}

// TestAdvertiseJoiner_PutWithLeaseCapabilityRefusalFallsBackToKV: a state
// machine without MVCC refuses the leased write; the granted lease is
// revoked and the record is written unleased.
func TestAdvertiseJoiner_PutWithLeaseCapabilityRefusalFallsBackToKV(t *testing.T) {
	leaseSvc, mvccSvc := newTestServices(t)
	kv := mapKV{}
	refusal := &service.CapabilityUnsupportedError{Message: "mvcc: not supported by this state machine"}
	a := newAdvertiser(leaseSvc, &refusingMVCCServicer{MVCCKVServicer: mvccSvc, err: refusal}, kv)

	if err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", nil, "0.59.0-alpha"); err != nil {
		t.Fatalf("AdvertiseJoiner: %v, want the unleased fallback to succeed", err)
	}
	assertUnleasedRecord(t, kv)
	leases, err := leaseSvc.Leases(context.Background())
	if err != nil {
		t.Fatalf("Leases: %v", err)
	}
	if len(leases) != 0 {
		t.Errorf("Leases() = %v, want none (the refused write's lease should have been revoked)", leases)
	}
}

// listingKV is a plain KV that also lists keys, as the store a member
// without MVCC serves activations and the told ledger from.
type listingKV map[string][]byte

func (m listingKV) Put(_ context.Context, key string, value []byte) error {
	m[key] = value
	return nil
}

func (m listingKV) ListAll(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for k := range m {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys, nil
}

// mvccNotConfigured refuses every read and write the way a state machine
// without MVCC does (the memory store).
type mvccNotConfigured struct {
	service.MVCCKVServicer
}

// ListAll fails as a linearizable read on the memory state machine does:
// the state machine's missing-subsystem error inside the service's ReadError.
func (mvccNotConfigured) ListAll(context.Context, string) ([]string, error) {
	return nil, &service.ReadError{Err: &statemachine.ServiceNotConfiguredError{Service: "mvcc"}}
}

// Put fails as a proposed MVCC write does: a capability refusal.
func (mvccNotConfigured) Put(context.Context, string, []byte) error {
	return fmt.Errorf("mvcc put: %w",
		&service.CapabilityUnsupportedError{Message: "statemachine: mvcc not configured"})
}

// TestActivatedFeatures_ReadsTheGatesKVWithoutMVCC proves a member whose
// state machine has no MVCC still reads the cluster's activations, and
// records what it told a joiner, in the plain KV instead of refusing the
// enrolment.
func TestActivatedFeatures_ReadsTheGatesKVWithoutMVCC(t *testing.T) {
	ctx := context.Background()
	leaseSvc, _ := newTestServices(t)
	kv := listingKV{featuregate.ActivationPrefix + "tenant-undo": nil}
	a := newAdvertiser(leaseSvc, mvccNotConfigured{}, kv)

	got, err := a.ActivatedFeatures(ctx)
	if err != nil {
		t.Fatalf("ActivatedFeatures: %v, want the plain-KV read to succeed", err)
	}
	if !slices.Equal(got, []string{"tenant-undo"}) {
		t.Fatalf("ActivatedFeatures = %v, want [tenant-undo]", got)
	}

	if err := a.RecordTold(ctx, 4, got); err != nil {
		t.Fatalf("RecordTold: %v, want the plain-KV write to succeed", err)
	}
	if _, ok := kv[featuregate.ToldPrefix+"tenant-undo/4"]; !ok {
		t.Fatalf("keys = %v; want the told key for tenant-undo/4 in the plain KV", kv)
	}
}

// TestActivatedFeatures_MVCCOnlyWithoutAListingKV proves the MVCC service
// is the ledger store only where no listing KV was wired, and its failure
// is returned.
func TestActivatedFeatures_MVCCOnlyWithoutAListingKV(t *testing.T) {
	leaseSvc, _ := newTestServices(t)
	sentinel := errors.New("store unavailable")
	a := newAdvertiser(leaseSvc, failingMVCC{err: sentinel}, mapKV{})
	if _, err := a.ActivatedFeatures(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("ActivatedFeatures = %v; want the MVCC read when the KV cannot list", err)
	}
	if _, err := a.RecordedFeatures(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("RecordedFeatures = %v; want the MVCC read when the KV cannot list", err)
	}
	b := newAdvertiser(leaseSvc, failingMVCC{err: sentinel}, nil)
	if err := b.RecordTold(context.Background(), 4, []string{"tenant-undo"}); !errors.Is(err, sentinel) {
		t.Fatalf("RecordTold = %v; want the MVCC write when no KV is wired", err)
	}
}

// TestRecordedFeatures_ListsEachRecordedFeatureOnce proves the enrolling
// member reads the features nodes recorded ahead of activation, once each,
// from the gate's KV.
func TestRecordedFeatures_ListsEachRecordedFeatureOnce(t *testing.T) {
	leaseSvc, _ := newTestServices(t)
	kv := listingKV{
		featuregate.RecordedPrefix + "tenant-undo/1":    nil,
		featuregate.RecordedPrefix + "tenant-undo/2":    nil,
		featuregate.RecordedPrefix + "command-caps/1":   nil,
		featuregate.ActivationPrefix + "guarded-writes": nil,
	}
	a := newAdvertiser(leaseSvc, mvccNotConfigured{}, kv)
	got, err := a.RecordedFeatures(context.Background())
	if err != nil {
		t.Fatalf("RecordedFeatures: %v", err)
	}
	if !slices.Equal(got, []string{"command-caps", "tenant-undo"}) {
		t.Fatalf("RecordedFeatures = %v, want [command-caps tenant-undo]", got)
	}
}

type failingMVCC struct {
	service.MVCCKVServicer
	err error
}

func (m failingMVCC) ListAll(context.Context, string) ([]string, error) { return nil, m.err }

func (m failingMVCC) Put(context.Context, string, []byte) error { return m.err }

// TestAdvertiseJoiner_OtherGrantErrorDoesNotFallBack: a grant failure that
// is not a capability refusal stays a *LeaseError and writes nothing.
func TestAdvertiseJoiner_OtherGrantErrorDoesNotFallBack(t *testing.T) {
	_, mvccSvc := newTestServices(t)
	kv := mapKV{}
	a := newAdvertiser(&refusingLeaseServicer{err: errors.New("lease grant unavailable")}, mvccSvc, kv)

	err := a.AdvertiseJoiner(context.Background(), 4, "10.0.0.4:63001", nil, "0.59.0-alpha")
	var leaseErr *joinadvertise.LeaseError
	if !errors.As(err, &leaseErr) {
		t.Fatalf("error = %T (%v), want *joinadvertise.LeaseError", err, err)
	}
	if len(kv) != 0 {
		t.Errorf("kv = %v, want nothing written on a non-capability lease error", kv)
	}
}

// TestAdvertiser_NoLedgerReaderRefusesWithErrNoActivationReader: an
// advertiser whose KV cannot list and which has no MVCC service cannot read
// the activation ledger, and one with neither a KV nor an MVCC service cannot
// write the told ledger; each answers ErrNoActivationReader instead of
// guessing an empty ledger.
func TestAdvertiser_NoLedgerReaderRefusesWithErrNoActivationReader(t *testing.T) {
	a := newAdvertiser(nil, nil, mapKV{})
	if _, err := a.ActivatedFeatures(context.Background()); !errors.Is(err, joinadvertise.ErrNoActivationReader) {
		t.Fatalf("ActivatedFeatures = %v, want ErrNoActivationReader without a listing KV or MVCC", err)
	}
	if _, err := a.RecordedFeatures(context.Background()); !errors.Is(err, joinadvertise.ErrNoActivationReader) {
		t.Fatalf("RecordedFeatures = %v, want ErrNoActivationReader without a listing KV or MVCC", err)
	}

	var bare joinadvertise.Advertiser
	err := bare.RecordTold(context.Background(), 4, []string{"tenant-undo"})
	var writeErr *joinadvertise.WriteError
	if !errors.As(err, &writeErr) || !errors.Is(err, joinadvertise.ErrNoActivationReader) {
		t.Fatalf("RecordTold = %T (%v), want a *WriteError wrapping ErrNoActivationReader", err, err)
	}
}

func TestErrorTypes_WrapAndDescribeTheUnderlyingCause(t *testing.T) {
	cause := errors.New("underlying failure")

	cases := []struct {
		name string
		err  interface {
			error
			Unwrap() error
		}
	}{
		{"EncodeError", &joinadvertise.EncodeError{Err: cause}},
		{"LeaseError", &joinadvertise.LeaseError{Err: cause}},
		{"WriteError", &joinadvertise.WriteError{Err: cause}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.err.Error() == "" {
				t.Error("Error() returned an empty string")
			}
			if !errors.Is(c.err, cause) {
				t.Errorf("Unwrap() did not expose the underlying cause")
			}
		})
	}
}
