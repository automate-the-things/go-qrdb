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
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

// TestClusterFault_PartitionIsolatesLeader cuts the leader of a 3-node
// cluster off from both followers at the UDP relays in front of every Raft
// listener, then heals the cut. While isolated, the old leader acknowledges
// no write and stops claiming leadership, and the majority elects a leader
// and serves. After the heal, the old leader follows the new one, serves
// again, and holds exactly what the majority holds: every acknowledged
// write, and none of the writes only it saw.
//
// No node restarts, so the seal type does not reach the fault: it runs once,
// under passphrase, the keyed strategy a production node is initialized with.
func TestClusterFault_PartitionIsolatesLeader(t *testing.T) {
	c := startFaultCluster(t, true, faultSealPassphrase)
	ledger := newWriteLedger("partition")
	client := mtlsHTTPClient(t, c.ca, faultWriteTimeout)

	// Every node reached every peer through the relays; were any path
	// direct, cutting the relays would partition nothing.
	for _, node := range c.nodes {
		if node.relay.Forwarded() == 0 {
			t.Fatalf("relay in front of node %d carried no traffic", node.replicaID)
		}
	}

	write := func(i int, key string) {
		t.Helper()
		c.putAcked(t, client, i, key, faultValue(key), faultRecoveryTimeout)
		ledger.attempted[key] = faultValue(key)
		ledger.acked[key] = struct{}{}
	}
	for n := range 9 {
		write(n%len(c.nodes), fmt.Sprintf("%s-before-%02d", ledger.prefix, n))
	}

	old, term := c.leader(t, []int{0, 1, 2}, 0, faultRecoveryTimeout)
	majority := c.others(old)
	c.isolate(t, old)
	cut := time.Now()
	// CheckQuorum: a leader that hears from no quorum for an election
	// timeout steps down on its own side of the cut. Watched from the cut:
	// see watchStepDown.
	stepDown := c.watchStepDown(t, old, cut, faultElectionBound)

	// Writes through the isolated leader, issued while it still believes it
	// leads. It can append them to its own log but never commit them.
	refused := c.minorityWrites(client, old, ledger.prefix+"-isolated-a", 5)

	next, nextTerm := c.electedWithin(t, majority, term, cut, faultElectionBound)
	t.Logf("isolated leader node %d (term %d): node %d elected in term %d after %v (bound %v)",
		c.nodes[old].replicaID, term, c.nodes[next].replicaID, nextTerm, time.Since(cut), faultElectionBound)
	for n := range 9 {
		write(majority[n%len(majority)], fmt.Sprintf("%s-majority-%02d", ledger.prefix, n))
	}

	c.waitNotLeader(t, old, stepDown)
	refusedLater := c.minorityWrites(client, old, ledger.prefix+"-isolated-b", 5)

	for _, outcomes := range []<-chan faultMinorityWrite{refused, refusedLater} {
		for w := range outcomes {
			if w.acked {
				t.Errorf("isolated node %d acknowledged %s", c.nodes[old].replicaID, w.key)
			}
			ledger.lost[w.key] = struct{}{}
		}
	}
	if c.nodes[old].relay.Dropped() == 0 {
		t.Fatalf("relay in front of isolated node %d dropped nothing", c.nodes[old].replicaID)
	}

	c.heal()
	leader := c.waitSettled(t, faultRecoveryTimeout)
	if leader == old {
		t.Fatalf("isolated node %d leads again after the heal; its log lacks the majority's writes", c.nodes[old].replicaID)
	}
	for n := range 9 {
		write(old, fmt.Sprintf("%s-after-%02d", ledger.prefix, n))
	}
	c.waitConverged(t, ledger, faultRecoveryTimeout)
}

// faultMinorityWrite is the outcome of one write through an isolated node.
type faultMinorityWrite struct {
	key   string
	acked bool
}

// minorityWrites issues n concurrent writes through node i and returns a
// channel that yields each outcome and closes once all have returned.
func (c *faultCluster) minorityWrites(client *http.Client, i int, prefix string, n int) <-chan faultMinorityWrite {
	out := make(chan faultMinorityWrite, n)
	var wg sync.WaitGroup
	for k := range n {
		wg.Go(func() {
			key := fmt.Sprintf("%s-%02d", prefix, k)
			out <- faultMinorityWrite{key: key, acked: c.put(client, i, key, faultValue(key))}
		})
	}
	go func() {
		wg.Wait()
		close(out)
	}()
	return out
}

// waitNotLeader waits for watch, node i's watchStepDown, and fails the test
// unless it saw node i stop reporting itself leader of the data shard within
// the bound.
func (c *faultCluster) waitNotLeader(t *testing.T, i int, watch <-chan faultStepDown) {
	t.Helper()
	w := <-watch
	if !w.answered {
		t.Fatalf("node %d was unobservable: no /status answer showed it step down within %v (last: %+v, %v; status %v)",
			c.nodes[i].replicaID, faultRecoveryTimeout, w.last, w.err, w.latency)
	}
	if w.stillLeads {
		t.Fatalf("node %d still leads %v after it was cut off (observed: %+v; status %v)", c.nodes[i].replicaID, w.bound, w.last, w.latency)
	}
}

// faultStepDown is what watchStepDown observed of an isolated node.
type faultStepDown struct {
	// answered: a /status answer decided the watch, either way.
	answered bool
	// stillLeads: the deciding answer, requested at least bound after the
	// cut, showed the node still leading.
	stillLeads bool
	bound      time.Duration
	last       faultShard
	err        error
	latency    time.Duration
}

// watchStepDown polls node i's /status in the background from the moment of
// the cut (since) and yields the first answer that decides whether it stepped
// down: one showing it no longer leads, or one requested at least bound after
// since that shows it still leads. Only a positive observation fails the
// bound; a failed status request observed nothing, so polling goes on, up to
// faultRecoveryTimeout.
//
// The watch starts at the cut, not after the majority has elected and
// written, because an isolated node answers /status only for a while: once
// its cluster-seal lease on the seal records runs out (clusterseal
// DefaultLease after its last read through a quorum) it refuses every request
// with 503 until the heal, /status included. Its step down, which CheckQuorum
// brings within an election timeout or two, has to be seen before then.
func (c *faultCluster) watchStepDown(t *testing.T, i int, since time.Time, bound time.Duration) <-chan faultStepDown {
	t.Helper()
	out := make(chan faultStepDown, 1)
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		w := faultStepDown{bound: bound}
		pollUntil(faultRecoveryTimeout, faultPollInterval, func() bool {
			select {
			case <-stop:
				return true
			default:
			}
			reqStart := time.Now()
			s, err := c.dataShard(i)
			w.latency = time.Since(reqStart)
			w.err = err
			if err != nil {
				return false
			}
			w.last = s
			if !s.IsLeader {
				w.answered = true
				return true
			}
			w.stillLeads = reqStart.Sub(since) >= bound
			w.answered = w.stillLeads
			return w.stillLeads
		})
		out <- w
	}()
	return out
}
