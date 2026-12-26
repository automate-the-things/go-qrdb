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

//go:build etcdconformance && etcdconformance_cluster

package storage

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"k8s.io/apiserver/pkg/storage/etcd3"
	clocktesting "k8s.io/utils/clock/testing"
)

const (
	// compactRevKey is the key the API servers' compactors race on. Its
	// version is their logical clock, its value the last compacted revision.
	compactRevKey = "compact_rev_key"
	// historyKey is written between rounds, so that every compaction has
	// history to remove.
	historyKey = "/compaction/history"

	compactionTimeout = 5 * time.Minute
)

// TestCompaction_RacedExactlyOneWins races the API server's compaction cycle
// from clients on all three nodes: in every round exactly one client's
// compare-and-swap succeeds, every other reads what that one wrote, and the
// compaction the winner then asks for is accepted.
func TestCompaction_RacedExactlyOneWins(t *testing.T) {
	forEachRace(t, func(ctx context.Context, t *testing.T, r *race) {
		for range 100 {
			r.round(ctx, t)
		}
	})
}

// TestCompaction_RequestedRevisionIsCompacted holds every node to the
// compaction the winner asked for: the history below the revision is gone, for
// a range and for a watch, and the history above it is not.
func TestCompaction_RequestedRevisionIsCompacted(t *testing.T) {
	forEachRace(t, func(ctx context.Context, t *testing.T, r *race) {
		compactions := 0
		for range 10 {
			rev := r.round(ctx, t)
			if rev == 0 {
				continue
			}
			compactions++
			for _, s := range r.nodes() {
				s.checkCompacted(ctx, t, rev)
			}
		}
		if compactions == 0 {
			t.Fatal("no round compacted")
		}
	})
}

// forEachRace runs test on both ways of racing: the compactor's requests
// issued by hand, from two clients per node released at once, each with a
// revision of its own; and the minor's own compactor, one per node.
func forEachRace(t *testing.T, test func(context.Context, *testing.T, *race)) {
	for _, mode := range []struct {
		name    string
		perNode int
		compete func(*testing.T, *race) func(context.Context, *testing.T)
	}{
		{"requests", 2, competeByHand},
		{"compactor", 1, competeWithCompactors},
	} {
		t.Run(mode.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), compactionTimeout)
			defer cancel()
			r := newRace(ctx, t, mode.perNode)
			r.compete = mode.compete(t, r)
			test(ctx, t, r)
		})
	}
}

// race is a set of simulated API servers that compact one database.
type race struct {
	// servers has the first client of every node, then the second, and so on.
	servers   []*apiServer
	nodeCount int
	// version is the compaction key's version, which every server expects.
	version int64
	// compete has every server go through the cycle once, all at the same
	// time, and returns when all are done.
	compete func(context.Context, *testing.T)
}

func newRace(ctx context.Context, t *testing.T, perNode int) *race {
	t.Helper()
	const env = "ETCD_CONFORMANCE_ENDPOINTS"
	endpoints := strings.Split(os.Getenv(env), ",")
	if len(endpoints) < 3 {
		t.Fatalf("%s names %d endpoints, want the three nodes'", env, len(endpoints))
	}
	r := &race{nodeCount: len(endpoints)}
	for range perNode {
		for _, e := range endpoints {
			// dial reads the endpoints from the environment. One of them,
			// so that the client cannot be answered by another node.
			t.Setenv(env, e)
			s := &apiServer{endpoint: e, client: dial(t)}
			s.KV = s.client.KV
			s.client.KV = s
			r.servers = append(r.servers, s)
		}
	}
	// A deleted key is at version 0, where a compactor starts.
	if _, err := r.servers[0].Delete(ctx, compactRevKey); err != nil {
		t.Fatalf("delete %s: %v", compactRevKey, err)
	}
	r.write(ctx, t)
	return r
}

// nodes is one server per node.
func (r *race) nodes() []*apiServer { return r.servers[:r.nodeCount] }

// write adds a revision to the history and returns it.
func (r *race) write(ctx context.Context, t *testing.T) int64 {
	t.Helper()
	resp, err := r.servers[0].Put(ctx, historyKey, strconv.FormatInt(r.version, 10))
	if err != nil {
		t.Fatalf("round %d: put %s: %v", r.version, historyKey, err)
	}
	return resp.Header.Revision
}

// round runs the cycle once and returns the revision the winner compacted at,
// 0 when it had none to ask for: a compactor's first win only takes the key.
func (r *race) round(ctx context.Context, t *testing.T) int64 {
	t.Helper()
	r.write(ctx, t)
	for _, s := range r.servers {
		s.attempts, s.compactions = nil, nil
	}
	r.compete(ctx, t)

	var winner *apiServer
	for _, s := range r.servers {
		if len(s.attempts) != 1 {
			t.Fatalf("round %d: %s made %d attempts, want 1", r.version, s.endpoint, len(s.attempts))
		}
		switch a := s.attempts[0]; {
		case a.err != nil:
			t.Fatalf("round %d: %s: compare-and-swap: %v", r.version, s.endpoint, a.err)
		case a.won && winner != nil:
			t.Fatalf("round %d: %s and %s both won", r.version, winner.endpoint, s.endpoint)
		case a.won:
			winner = s
		}
	}
	if winner == nil {
		t.Fatalf("round %d: no client won", r.version)
	}
	r.version++
	put := winner.attempts[0].put
	for _, s := range r.servers {
		if s == winner {
			continue
		}
		if a := s.attempts[0]; a.readVersion != r.version || a.read != put {
			t.Errorf("round %d: the loser on %s read %q at version %d, want the winner's %q at version %d",
				r.version-1, s.endpoint, a.read, a.readVersion, put, r.version)
		}
		if len(s.compactions) != 0 {
			t.Errorf("round %d: the loser on %s compacted at %d", r.version-1, s.endpoint, s.compactions[0].rev)
		}
	}
	rev, err := strconv.ParseInt(put, 10, 64)
	if err != nil {
		t.Fatalf("round %d: the winner wrote %q, want a revision", r.version-1, put)
	}
	if rev == 0 {
		return 0
	}
	if len(winner.compactions) != 1 || winner.compactions[0].rev != rev {
		t.Fatalf("round %d: the winner asked for the compactions %v, want one at %d", r.version-1, winner.compactions, rev)
	}
	if c := winner.compactions[0]; c.before != nil {
		t.Fatalf("round %d: %s: read at %d before the compaction at %d: %v", r.version-1, winner.endpoint, rev-1, rev, c.before)
	} else if c.err != nil {
		t.Fatalf("round %d: %s: compact at %d: %v", r.version-1, winner.endpoint, rev, c.err)
	}
	return rev
}

// competeByHand issues the requests of the API server's compactor. Every
// server asks for a revision of its own, so that the value a loser reads names
// the winner.
func competeByHand(_ *testing.T, r *race) func(context.Context, *testing.T) {
	return func(ctx context.Context, t *testing.T) {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, s := range r.servers {
			rev := r.write(ctx, t)
			wg.Go(func() {
				<-start
				resp, err := s.Txn(ctx).
					If(clientv3.Compare(clientv3.Version(compactRevKey), "=", r.version)).
					Then(clientv3.OpPut(compactRevKey, strconv.FormatInt(rev, 10))).
					Else(clientv3.OpGet(compactRevKey)).
					Commit()
				if err == nil && resp.Succeeded {
					_, _ = s.Compact(ctx, rev) // recorded, and checked by round
				}
			})
		}
		close(start)
		wg.Wait()
	}
}

// competeWithCompactors starts the minor's own compactor once per server. Each
// waits on a clock of its own, stepped when all of them wait, so every
// compactor goes through its cycle once per round.
func competeWithCompactors(t *testing.T, r *race) func(context.Context, *testing.T) {
	const interval = time.Minute
	type compactor interface {
		etcd3.Compactor
		Stop()
	}
	clocks := make([]*clocktesting.FakeClock, len(r.servers))
	compactors := make([]compactor, len(r.servers))
	for i, s := range r.servers {
		clocks[i] = clocktesting.NewFakeClock(time.Now())
		// StartCompactorPerEndpoint is for one compactor in a process.
		compactors[i] = etcd3.NewCompactor(s.client.Client, interval, clocks[i], func() {})
		t.Cleanup(compactors[i].Stop)
	}
	// A compactor waits again only after its transaction and compaction are
	// recorded; the clock's lock orders those writes before the test's reads.
	wait := func(ctx context.Context, t *testing.T) {
		t.Helper()
		for i, c := range clocks {
			for !c.HasWaiters() {
				select {
				case <-ctx.Done():
					t.Fatalf("round %d: the compactor on %s never finished", r.version, r.servers[i].endpoint)
				case <-time.After(time.Millisecond):
				}
			}
		}
	}
	return func(ctx context.Context, t *testing.T) {
		t.Helper()
		wait(ctx, t)
		for _, c := range clocks {
			c.Step(interval)
		}
		wait(ctx, t)
		// Winner or loser, each now knows the revision compacted at.
		for i, c := range compactors {
			if got, want := c.CompactRevision(), compactors[0].CompactRevision(); got != want {
				t.Errorf("round %d: the compactor on %s knows compact revision %d, the one on %s %d",
					r.version, r.servers[i].endpoint, got, r.servers[0].endpoint, want)
			}
		}
	}
}

// apiServer is one simulated API server's client, on one node. It is that
// client's KV, and records the compaction cycle's requests.
type apiServer struct {
	clientv3.KV
	endpoint    string
	client      *kubernetes.Client
	attempts    []attempt
	compactions []compaction
}

// attempt is one compare-and-swap on the compaction key: what it would put,
// whether it did, and what it read when it did not.
type attempt struct {
	put         string
	won         bool
	read        string
	readVersion int64
	err         error
}

// compaction is one compaction request. before is the error of a read just
// below the revision, made right before the request.
type compaction struct {
	rev         int64
	before, err error
}

func (s *apiServer) Txn(ctx context.Context) clientv3.Txn {
	return &recordedTxn{Txn: s.KV.Txn(ctx), server: s}
}

func (s *apiServer) Compact(ctx context.Context, rev int64, opts ...clientv3.CompactOption) (*clientv3.CompactResponse, error) {
	c := compaction{rev: rev}
	if got, err := s.Get(ctx, historyKey, clientv3.WithRev(rev-1)); err != nil {
		c.before = err
	} else if len(got.Kvs) != 1 {
		c.before = errors.New(historyKey + " is not there")
	}
	resp, err := s.KV.Compact(ctx, rev, opts...)
	c.err = err
	s.compactions = append(s.compactions, c)
	return resp, err
}

// checkCompacted holds the server's node to a compaction at rev. It reads
// below rev and above it, never at it: etcd serves the compacted revision
// itself, which the listener refuses (#3027).
func (s *apiServer) checkCompacted(ctx context.Context, t *testing.T, rev int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// The range goes first. It is linearizable, so the node has applied the
	// compaction once it answers; a watch does not wait for that.
	if _, err := s.Get(ctx, historyKey, clientv3.WithRev(rev-1)); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Errorf("%s: range at %d, compacted at %d: error %v, want %v", s.endpoint, rev-1, rev, err, rpctypes.ErrCompacted)
	}
	// The winner's own put is above rev, so this revision exists.
	if got, err := s.Get(ctx, historyKey, clientv3.WithRev(rev+1)); err != nil || len(got.Kvs) != 1 {
		t.Errorf("%s: range at %d, compacted at %d: %v, %v, want one key", s.endpoint, rev+1, rev, got, err)
	}
	resp, ok := <-s.client.Watch(ctx, historyKey, clientv3.WithRev(rev-1))
	if !ok || !errors.Is(resp.Err(), rpctypes.ErrCompacted) || resp.CompactRevision != rev {
		t.Errorf("%s: watch from %d, compacted at %d: error %v with compact revision %d and %d events, want %v with %d",
			s.endpoint, rev-1, rev, resp.Err(), resp.CompactRevision, len(resp.Events), rpctypes.ErrCompacted, rev)
	}
}

// recordedTxn records a transaction of the compaction cycle on its server.
type recordedTxn struct {
	clientv3.Txn
	server *apiServer
	put    string
}

func (x *recordedTxn) If(cs ...clientv3.Cmp) clientv3.Txn {
	x.Txn = x.Txn.If(cs...)
	return x
}

func (x *recordedTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	x.put = string(ops[0].ValueBytes())
	x.Txn = x.Txn.Then(ops...)
	return x
}

func (x *recordedTxn) Else(ops ...clientv3.Op) clientv3.Txn {
	x.Txn = x.Txn.Else(ops...)
	return x
}

func (x *recordedTxn) Commit() (*clientv3.TxnResponse, error) {
	resp, err := x.Txn.Commit()
	a := attempt{put: x.put, err: err}
	if err == nil {
		a.won = resp.Succeeded
		if !a.won {
			if kvs := resp.Responses[0].GetResponseRange().Kvs; len(kvs) == 1 {
				a.read, a.readVersion = string(kvs[0].Value), kvs[0].Version
			}
		}
	}
	x.server.attempts = append(x.server.attempts, a)
	return resp, err
}
