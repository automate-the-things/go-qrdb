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

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

const (
	leasedEmailIndex  = "idx-leased-email"
	leasedStatusIndex = "idx-leased-status"

	// leasedIndexTTL outlives every test here, so no lease expires in one.
	leasedIndexTTL = 3600
)

// indexMismatchError reports a member whose index answers other keys than the
// ones whose live records hold the value.
type indexMismatchError struct {
	Port         int
	Index, Value string
	Got, Want    []string
}

func (e *indexMismatchError) Error() string {
	return fmt.Sprintf("port %d: %s=%s answers %v, want %v", e.Port, e.Index, e.Value, e.Got, e.Want)
}

// indexedStep is one write of a key: a put of value, under a lease or not, or
// a delete.
type indexedStep struct {
	key    string
	email  string
	status string
	raw    string // the whole value, in place of the document
	leased bool
	del    bool
}

func (s indexedStep) value() []byte {
	if s.raw != "" {
		return []byte(s.raw)
	}
	return restartDoc(s.email, s.status)
}

// indexedSteps mixes puts through the KV service and, under a lease, through
// the MVCC service with deletes, so that each way a record can replace or
// remove another's entries occurs.
var indexedSteps = []indexedStep{
	{key: "li/plain", email: "plain@example.com", status: "new"},
	{key: "li/leased", email: "leased@example.com", status: "new", leased: true},

	{key: "li/leased-twice", email: "first@example.com", status: "new", leased: true},
	{key: "li/leased-twice", email: "second@example.com", status: "done", leased: true},

	{key: "li/plain-then-leased", email: "before@example.com", status: "new"},
	{key: "li/plain-then-leased", email: "after@example.com", status: "done", leased: true},

	{key: "li/leased-then-plain", email: "under@example.com", status: "new", leased: true},
	{key: "li/leased-then-plain", email: "released@example.com", status: "done"},

	{key: "li/plain-no-json", email: "gone-plain@example.com", status: "new"},
	{key: "li/plain-no-json", raw: "no JSON object"},

	{key: "li/leased-no-json", email: "gone-leased@example.com", status: "new", leased: true},
	{key: "li/leased-no-json", raw: "no JSON object", leased: true},

	{key: "li/plain-deleted", email: "deleted-plain@example.com", status: "new"},
	{key: "li/plain-deleted", del: true},

	{key: "li/leased-deleted", email: "deleted-leased@example.com", status: "new", leased: true},
	{key: "li/leased-deleted", del: true},

	// A unique value is free again once the record that held it is gone.
	{key: "li/reuses-email", email: "deleted-leased@example.com", status: "done", leased: true},
}

// expectedIndexKeys returns, for each index, every value a step wrote and the
// keys whose last step holds it.
func expectedIndexKeys(steps []indexedStep) map[string]map[string][]string {
	want := map[string]map[string][]string{leasedEmailIndex: {}, leasedStatusIndex: {}}
	live := map[string]indexedStep{}
	for _, s := range steps {
		if s.raw == "" && !s.del {
			want[leasedEmailIndex][s.email] = nil
			want[leasedStatusIndex][s.status] = nil
		}
		live[s.key] = s
	}
	for _, key := range slices.Sorted(maps.Keys(live)) {
		if s := live[key]; s.raw == "" && !s.del {
			want[leasedEmailIndex][s.email] = append(want[leasedEmailIndex][s.email], key)
			want[leasedStatusIndex][s.status] = append(want[leasedStatusIndex][s.status], key)
		}
	}
	return want
}

// indexKeys returns the keys port answers for one value of an index, sorted.
func indexKeys(client *http.Client, port int, index, value string) ([]string, error) {
	params := url.Values{"index_name": {index}, "value": {value}}
	resp, err := client.Get(adminURL(port, "/index/query?"+params.Encode()))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("port %d: query %s=%s: status %d, body %s", port, index, value, resp.StatusCode, body)
	}
	var result indexQueryResult
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, err
	}
	return slices.Sorted(slices.Values(result.Keys)), nil
}

// waitForIndexKeys waits until port answers exactly want for every value of
// both indexes.
func waitForIndexKeys(t *testing.T, client *http.Client, port int, want map[string]map[string][]string) {
	t.Helper()
	awaitClusterCondition(t, 60*time.Second, "each index answers its live records", func() error {
		for index, values := range want {
			for value, keys := range values {
				got, err := indexKeys(client, port, index, value)
				if err != nil {
					return err
				}
				if !slices.Equal(got, keys) {
					return &indexMismatchError{Port: port, Index: index, Value: value, Got: got, Want: keys}
				}
			}
		}
		return nil
	})
}

// On every member of a three-node cluster, and again after all three restart,
// a query of a unique and of a plain index answers exactly the live records
// that hold the value, whether each put carried a lease or not.
func TestLeasedPut_IndexQueryAgrees(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			t.Parallel()
			c := newRestartableCluster(t, smType)
			leader := c.start(t, 1)
			client := mtlsHTTPClient(t, c.ca, 10*time.Second)
			for _, def := range []map[string]any{
				{"name": leasedEmailIndex, "field_name": "email", "unique": true},
				{"name": leasedStatusIndex, "field_name": "status"},
			} {
				body, status := postRetryingRetryable(t, client, adminURL(leader, "/index/create"), retryableCreateWindow, def)
				if status != http.StatusOK {
					t.Fatalf("create %v: status %d, body %s", def["name"], status, body)
				}
			}
			waitForFeatureActive(t, c.logs, featuregate.IndexedWrites, 90*time.Second)

			query := fmt.Sprintf("?lease-id=%d", httpLeaseGrant(t, c.ca, leader, leasedIndexTTL).ID)
			for i, s := range indexedSteps {
				method, value, params := http.MethodPut, s.value(), ""
				if s.leased {
					params = query
				}
				if s.del {
					method, value = http.MethodDelete, nil
				}
				if code, body := kvRequest(t, client, method, leader, "", s.key, value, params); code/100 != 2 {
					t.Fatalf("step %d (%+v): status %d, body %s", i, s, code, body)
				}
			}

			want := expectedIndexKeys(indexedSteps)
			for _, port := range c.adminPorts {
				waitForIndexKeys(t, client, port, want)
			}

			c.stop(t)
			c.start(t, 2)
			for _, port := range c.adminPorts {
				waitForIndexKeys(t, client, port, want)
			}
		})
	}
}

// activeHost is a member of a group in which every feature is active.
type activeHost struct{ *raftbackend.HostAdapter }

var _ service.FeatureGatedHost = activeHost{}

func (activeHost) FeatureEnabled(uint64, feature.Feature) bool { return true }

// groupMember is one member's services over a shard the whole group serves.
type groupMember struct {
	kv     service.KVServicer
	mvcc   service.MVCCKVServicer
	index  service.IndexServicer
	leases service.LeaseServicer
}

// serviceStep is one write through a service, and the record its key holds
// afterwards.
type serviceStep struct {
	indexedStep
	write func(ctx context.Context, m groupMember, key string, value []byte) error
}

// notAppliedError reports a conditional write that changed nothing.
type notAppliedError struct{ Key string }

func (e *notAppliedError) Error() string {
	return "the conditional write of " + e.Key + " did not apply"
}

func applied(key string, ok bool, err error) error {
	if err == nil && !ok {
		return &notAppliedError{Key: key}
	}
	return err
}

// Over a group of three members, a query of each index answers, on every
// member and again after all of them reopen the shard, exactly the live
// records that hold the value, after puts, conditional puts, swaps and
// deletes of both services have replaced and removed each other's records.
func TestIndexedWrites_BothServicesAgree(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			t.Parallel()
			testBothServicesAgree(t, smType)
		})
	}
}

func testBothServicesAgree(t *testing.T, smType string) {
	const shardID = 9004
	ctx, cancel := context.WithTimeout(context.Background(), 2*raftharness.Bound)
	defer cancel()

	cluster := raftharness.NewCluster(t, 3)
	voters := map[uint64]string{}
	for i, addr := range cluster.Addrs {
		voters[uint64(i+1)] = addr
	}
	open := func() []groupMember {
		members := make([]groupMember, len(cluster.Hosts))
		for i, h := range cluster.Hosts {
			lessor := lease.NewLessor()
			create := store.NewMVCCCreateFuncWith(nil, store.WithLessor(lessor))
			var opts []service.MVCCKVServiceOption
			if smType == "pebble" {
				create = store.NewPebbleCreateFuncWith(nil, func(s *store.PebbleStateMachine) { s.SetLessor(lessor) })
				opts = append(opts, service.WithoutRevisionHistory())
			}
			if err := h.StartShard(voters, false, create, quicraftconfig.Config{
				ShardID: shardID, ReplicaID: uint64(i + 1), MemberIdentities: cluster.Identities,
			}); err != nil {
				t.Fatalf("StartShard(member %d): %v", i+1, err)
			}
			host := activeHost{raftbackend.New(h)}
			members[i] = groupMember{
				kv:     service.NewKVService(host, shardID),
				mvcc:   service.NewMVCCKVService(host, shardID, opts...),
				index:  service.NewIndexService(host, shardID),
				leases: service.NewLeaseService(host, shardID),
			}
		}
		cluster.WaitReadable(t, shardID, cluster.Hosts...)
		return members
	}
	members := open()

	// onLeader runs write through each member in turn until the leader takes it.
	onLeader := func(what string, write func(m groupMember) error) {
		t.Helper()
		for {
			for _, m := range members {
				err := write(m)
				var elsewhere *service.NotLeaderError
				if errors.As(err, &elsewhere) {
					continue
				}
				if err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("%s: no member led the shard: %v", what, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}

	onLeader("create the unique index", func(m groupMember) error {
		return m.index.CreateIndex(ctx, leasedEmailIndex, "email", service.IndexConfig{CaseSensitive: true, Unique: true})
	})
	onLeader("create the plain index", func(m groupMember) error {
		return m.index.CreateIndex(ctx, leasedStatusIndex, "status", service.IndexConfig{CaseSensitive: true})
	})
	var leaseID int64
	onLeader("grant a lease", func(m groupMember) error {
		granted, err := m.leases.Grant(ctx, leasedIndexTTL)
		if err == nil {
			leaseID = granted.ID
		}
		return err
	})

	kvPut := func(ctx context.Context, m groupMember, key string, value []byte) error {
		return m.kv.Put(ctx, key, value)
	}
	kvPutIfAbsent := func(ctx context.Context, m groupMember, key string, value []byte) error {
		ok, err := m.kv.PutIfAbsent(ctx, key, value)
		return applied(key, ok, err)
	}
	kvDelete := func(ctx context.Context, m groupMember, key string, _ []byte) error { return m.kv.Delete(ctx, key) }
	kvSwap := func(old []byte) func(context.Context, groupMember, string, []byte) error {
		return func(ctx context.Context, m groupMember, key string, value []byte) error {
			ok, err := m.kv.CompareAndSwap(ctx, key, old, value)
			return applied(key, ok, err)
		}
	}
	mvccPut := func(ctx context.Context, m groupMember, key string, value []byte) error {
		return m.mvcc.Put(ctx, key, value)
	}
	mvccPutIfAbsent := func(ctx context.Context, m groupMember, key string, value []byte) error {
		ok, err := m.mvcc.PutIfAbsent(ctx, key, value)
		return applied(key, ok, err)
	}
	mvccDelete := func(ctx context.Context, m groupMember, key string, _ []byte) error { return m.mvcc.Delete(ctx, key) }
	mvccSwap := func(old []byte) func(context.Context, groupMember, string, []byte) error {
		return func(ctx context.Context, m groupMember, key string, value []byte) error {
			ok, err := m.mvcc.CompareAndSwap(ctx, key, old, value)
			return applied(key, ok, err)
		}
	}
	mvccLeased := func(ctx context.Context, m groupMember, key string, value []byte) error {
		_, err := m.mvcc.PutWithLease(ctx, key, value, leaseID)
		return err
	}

	steps := []serviceStep{
		{indexedStep{key: "bs/kv-mvcc", email: "1a@example.com", status: "new"}, kvPut},
		{indexedStep{key: "bs/kv-mvcc", email: "1b@example.com", status: "done"}, mvccPut},

		{indexedStep{key: "bs/mvcc-kv", email: "2a@example.com", status: "new"}, mvccPut},
		{indexedStep{key: "bs/mvcc-kv", email: "2b@example.com", status: "done"}, kvPut},

		{indexedStep{key: "bs/absent-delete", email: "3a@example.com", status: "new"}, kvPutIfAbsent},
		{indexedStep{key: "bs/absent-delete", del: true}, mvccDelete},

		{indexedStep{key: "bs/put-delete", email: "4a@example.com", status: "new"}, mvccPut},
		{indexedStep{key: "bs/put-delete", del: true}, kvDelete},

		{indexedStep{key: "bs/leased-delete", email: "5a@example.com", status: "new"}, mvccLeased},
		{indexedStep{key: "bs/leased-delete", del: true}, mvccDelete},

		{indexedStep{key: "bs/absent-swap", email: "6a@example.com", status: "new"}, mvccPutIfAbsent},
		{indexedStep{key: "bs/absent-swap", email: "6b@example.com", status: "done"}, mvccSwap(restartDoc("6a@example.com", "new"))},

		{indexedStep{key: "bs/put-swap-no-json", email: "7a@example.com", status: "new"}, kvPut},
		{indexedStep{key: "bs/put-swap-no-json", raw: "no JSON object"}, kvSwap(restartDoc("7a@example.com", "new"))},

		{indexedStep{key: "bs/leased-no-json", email: "8a@example.com", status: "new"}, mvccLeased},
		{indexedStep{key: "bs/leased-no-json", raw: "no JSON object"}, mvccPut},

		// Each value a record gave up is free for another service's record.
		{indexedStep{key: "bs/reuse-mvcc", email: "3a@example.com", status: "done"}, mvccPutIfAbsent},
		{indexedStep{key: "bs/reuse-kv", email: "5a@example.com", status: "done"}, kvPut},
	}
	records := make([]indexedStep, len(steps))
	for i, s := range steps {
		records[i] = s.indexedStep
		onLeader(fmt.Sprintf("step %d (%s)", i, s.key), func(m groupMember) error {
			return s.write(ctx, m, s.key, s.value())
		})
	}

	want := expectedIndexKeys(records)
	assertEveryMember := func(when string) {
		t.Helper()
		for i, m := range members {
			for index, values := range want {
				for value, keys := range values {
					found, err := m.index.Query(ctx, index, []byte(value))
					if err != nil {
						t.Fatalf("%s: member %d: query %s=%s: %v", when, i+1, index, value, err)
					}
					got := make([]string, len(found))
					for j, key := range found {
						got[j] = string(key)
					}
					slices.Sort(got)
					if !slices.Equal(got, keys) {
						t.Errorf("%s: member %d: %s=%s answers %v, want %v", when, i+1, index, value, got, keys)
					}
				}
			}
		}
	}
	assertEveryMember("after the writes")

	for i, h := range cluster.Hosts {
		if err := h.StopShard(shardID); err != nil {
			t.Fatalf("StopShard(member %d): %v", i+1, err)
		}
	}
	members = open()
	assertEveryMember("after every member reopened the shard")
}

// A leased put that takes a unique value another record holds is refused on
// every transport with the error code a KV put of it gets, and the key keeps
// the value and the lease it had.
func TestLeasedPut_UniqueConflictOnEveryTransport(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			t.Parallel()
			node := startMultiProtocolNodeWithSM(t, smType)
			admin := mtlsHTTPClient(t, node.ca, 10*time.Second)
			def := map[string]any{"name": leasedEmailIndex, "field_name": "email", "unique": true}
			if body, status := postRetryingRetryable(t, admin, adminURL(node.restPort, "/index/create"), retryableCreateWindow, def); status != http.StatusOK {
				t.Fatalf("create the unique index: status %d, body %s", status, body)
			}
			for _, proto := range multiProtocols {
				t.Run(proto.name, func(t *testing.T) {
					client := sdkClientForProtocolAs(t, node, proto, node.clientCert, node.clientKey)
					defer client.Close()
					ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
					defer cancel()
					if err := client.Connect(ctx); err != nil {
						t.Fatalf("connect: %v", err)
					}
					assertLeasedPutConflict(t, ctx, client, proto.name)
				})
			}
		})
	}
}

// keyPresentError reports a key that is still readable after the lease it
// should be bound to was revoked.
type keyPresentError struct{ Key string }

func (e *keyPresentError) Error() string { return "key " + e.Key + " outlives its lease" }

func assertLeasedPutConflict(t *testing.T, ctx context.Context, client *sdk.Client, proto string) {
	t.Helper()
	grant := func() int64 {
		lease, err := client.Lease().LeaseGrant(ctx, leasedIndexTTL)
		if err != nil {
			t.Fatalf("lease grant: %v", err)
		}
		return lease.ID
	}
	doc := func(name string) []byte { return restartDoc(name+"-"+proto+"@example.com", "new") }
	holder, other, plain := "lc/"+proto+"/holder", "lc/"+proto+"/other", "lc/"+proto+"/plain"

	// The node indexes a leased put once its feature gate is open.
	first := grant()
	probe := "lc/" + proto + "/probe"
	awaitClusterCondition(t, 60*time.Second, "a leased put is indexed", func() error {
		if _, err := client.MVCC().PutWithLease(ctx, probe, doc("probe"), first); err != nil {
			return err
		}
		got, err := client.Index().IndexQuery(ctx, leasedEmailIndex, "probe-"+proto+"@example.com")
		if err != nil {
			return err
		}
		if !slices.Equal(got.Keys, []string{probe}) {
			return &indexMismatchError{Index: leasedEmailIndex, Value: "probe", Got: got.Keys, Want: []string{probe}}
		}
		return nil
	})

	if err := client.KV().Put(ctx, holder, doc("held")); err != nil {
		t.Fatalf("put the holder: %v", err)
	}
	if _, err := client.MVCC().PutWithLease(ctx, other, doc("own"), first); err != nil {
		t.Fatalf("put the other key: %v", err)
	}

	if err := client.KV().Put(ctx, plain, doc("held")); !sdk.IsDatabaseErrorCode(err, sdk.ErrConflict) {
		t.Fatalf("KV put of the held value = %v (%T), want sdk.ErrConflict", err, err)
	}
	second := grant()
	if _, err := client.MVCC().PutWithLease(ctx, other, doc("held"), second); !sdk.IsDatabaseErrorCode(err, sdk.ErrConflict) {
		t.Fatalf("leased put of the held value = %v (%T), want sdk.ErrConflict", err, err)
	}

	// The refused put's lease does not hold the key; the lease before it does.
	if err := client.Lease().LeaseRevoke(ctx, second); err != nil {
		t.Fatalf("revoke the refused put's lease: %v", err)
	}
	if got, err := client.KV().Get(ctx, other); err != nil || !bytes.Equal(got, doc("own")) {
		t.Fatalf("after the refusal the key reads %q, %v; want %q", got, err, doc("own"))
	}
	if err := client.Lease().LeaseRevoke(ctx, first); err != nil {
		t.Fatalf("revoke the key's lease: %v", err)
	}
	awaitClusterCondition(t, 30*time.Second, "the key goes with its lease", func() error {
		exists, err := client.KV().Exists(ctx, other)
		if err == nil && exists {
			return &keyPresentError{Key: other}
		}
		return err
	})
}
