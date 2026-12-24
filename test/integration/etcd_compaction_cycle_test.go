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

//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestEtcd_CompactionCycleRace runs the compaction cycle of the Kubernetes API
// server on a three-node cluster. In each round every client offers a revision
// of its own in a compare-and-swap on the version of one key; the one that wins
// compacts at its revision, and the others take the key's new version from the
// Else branch into the next round, as an API server does. All clients reach the
// cluster through the one listener that holds the database's port on this host.
func TestEtcd_CompactionCycleRace(t *testing.T) {
	const (
		compactKey = "compact_rev_key"
		registry   = "/registry/"
		clients    = 4
		rounds     = 6
	)
	_, etcdPort, ca := startThreeNodesWithEtcd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	clis := make([]*clientv3.Client, clients)
	for i := range clis {
		clis[i] = newEtcdClient(t, ca, etcdPort)
	}
	put := func(c *clientv3.Client, key, value string) int64 {
		t.Helper()
		resp, err := c.Put(ctx, key, value)
		if err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
		return resp.Header.Revision
	}
	// live reads every registry key, at the current revision for rev 0.
	live := func(c *clientv3.Client, rev int64) *clientv3.GetResponse {
		t.Helper()
		resp, err := c.Get(ctx, registry, clientv3.WithPrefix(), clientv3.WithRev(rev))
		if err != nil {
			t.Fatalf("Get %s at revision %d: %v", registry, rev, err)
		}
		return resp
	}
	sameKV := func(a, b *mvccpb.KeyValue) bool {
		return string(a.Key) == string(b.Key) && string(a.Value) == string(b.Value) &&
			a.CreateRevision == b.CreateRevision && a.ModRevision == b.ModRevision && a.Version == b.Version
	}

	// The cluster activates transactions, which deletes also need, a few
	// seconds after it boots; until then they are refused before any effect.
	var gateErr error
	if !pollUntil(90*time.Second, 250*time.Millisecond, func() bool {
		_, gateErr = clis[0].Delete(ctx, registry+"absent")
		return gateErr == nil || !strings.Contains(gateErr.Error(), "is not active yet")
	}) || gateErr != nil {
		t.Fatalf("Delete of an absent key once the cluster is up: %v", gateErr)
	}

	put(clis[0], registry+"untouched", "kept")

	// versions is the version of compactKey each client believes in; it starts
	// at 0, the version of an absent key.
	versions := make([]int64, clients)
	for round := range rounds {
		// Every client writes, so each offers a different revision and the
		// value of compactKey names the winner. A key is deleted per round, so
		// the compaction also passes over a tombstone.
		doomed := registry + "doomed"
		put(clis[0], doomed, strconv.Itoa(round))
		if _, err := clis[0].Delete(ctx, doomed); err != nil {
			t.Fatalf("round %d: Delete: %v", round, err)
		}
		revs := make([]int64, clients)
		for i, c := range clis {
			revs[i] = put(c, fmt.Sprintf("%spod-%d", registry, i), fmt.Sprintf("round-%d", round))
		}
		before := live(clis[0], 0)
		if want := clients + 1; len(before.Kvs) != want {
			t.Fatalf("round %d: %d live keys, want %d: %v", round, len(before.Kvs), want, before.Kvs)
		}
		// Every revision a winner may compact away is readable until then.
		for _, rev := range revs {
			live(clis[0], rev-1)
		}

		var (
			wg          sync.WaitGroup
			start       = make(chan struct{})
			txns        = make([]*clientv3.TxnResponse, clients)
			txnErrs     = make([]error, clients)
			compactErrs = make([]error, clients)
		)
		for i, c := range clis {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				txns[i], txnErrs[i] = c.Txn(ctx).
					If(clientv3.Compare(clientv3.Version(compactKey), "=", versions[i])).
					Then(clientv3.OpPut(compactKey, strconv.FormatInt(revs[i], 10))).
					Else(clientv3.OpGet(compactKey)).
					Commit()
				if txnErrs[i] == nil && txns[i].Succeeded {
					_, compactErrs[i] = c.Compact(ctx, revs[i])
				}
			}()
		}
		close(start)
		wg.Wait()
		if err := errors.Join(txnErrs...); err != nil {
			t.Fatalf("round %d: Txn: %v", round, err)
		}
		if err := errors.Join(compactErrs...); err != nil {
			t.Fatalf("round %d: the winner's Compact: %v", round, err)
		}

		var winners []int
		for i, resp := range txns {
			if resp.Succeeded {
				winners = append(winners, i)
			}
		}
		if len(winners) != 1 {
			t.Fatalf("round %d: winners %v, want exactly one", round, winners)
		}
		winner := winners[0]
		compacted := revs[winner]
		wantVersion := int64(round + 1)
		for i, resp := range txns {
			if i == winner {
				versions[i]++
				continue
			}
			kvs := resp.Responses[0].GetResponseRange().Kvs
			if len(kvs) != 1 || string(kvs[0].Value) != strconv.FormatInt(compacted, 10) || kvs[0].Version != wantVersion {
				t.Fatalf("round %d: client %d lost and read %v, want client %d's value %d at version %d",
					round, i, kvs, winner, compacted, wantVersion)
			}
			versions[i] = kvs[0].Version
		}

		// What the compaction did is the same for the winner and the losers.
		for i, c := range clis {
			if _, err := c.Get(ctx, registry, clientv3.WithPrefix(), clientv3.WithRev(compacted-1)); !errors.Is(err, rpctypes.ErrCompacted) {
				t.Fatalf("round %d: client %d: Get at %d, compacted at %d: err = %v, want %v",
					round, i, compacted-1, compacted, err, rpctypes.ErrCompacted)
			}
			latest := live(c, 0)
			for _, got := range []*clientv3.GetResponse{latest, live(c, latest.Header.Revision)} {
				if !slices.EqualFunc(got.Kvs, before.Kvs, sameKV) {
					t.Fatalf("round %d: client %d: live keys after Compact = %v, want %v", round, i, got.Kvs, before.Kvs)
				}
			}
		}

		loser := clis[(winner+1)%clients]
		if _, err := loser.Compact(ctx, compacted); !errors.Is(err, rpctypes.ErrCompacted) {
			t.Fatalf("round %d: second Compact at %d: err = %v, want %v", round, compacted, err, rpctypes.ErrCompacted)
		}
		// Far above the current revision: the store may take other writes.
		future := live(loser, 0).Header.Revision + 1_000_000
		if _, err := loser.Compact(ctx, future); !errors.Is(err, rpctypes.ErrFutureRev) {
			t.Fatalf("round %d: Compact at %d: err = %v, want %v", round, future, err, rpctypes.ErrFutureRev)
		}
	}
}
