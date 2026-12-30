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
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// leaseReaders is how many clients read through the old leader at once in a
// lease probe. Several make it likely that one read reaches the old leader
// on the first tick after it resumes, which is the read a lease measured in
// ticks rather than elapsed time would wrongly serve.
const leaseReaders = 8

// TestClusterFault_LeaseReadAfterLeaderChange proves that a leader's read
// lease never serves a value a successor has overwritten. lease_read is on,
// as it is by default, so a leader answers a linearizable read from its lease
// without a heartbeat round. In each case the leader of a 3-node cluster loses
// its followers, the majority elects a successor and overwrites a key, and
// clients reading that key through the old leader must never see the old
// value once the overwrite has been acknowledged:
//
//   - isolated: the leader is cut off at the relays and keeps running, so its
//     lease ages out while it still believes it leads;
//   - paused and isolated: the leader is stopped with SIGSTOP, cut off and
//     resumed after the overwrite, so its first tick finds acknowledgements
//     taken before the pause and the reads queued during it;
//   - paused: as above, but resumed with its links restored, so it hears the
//     new term as soon as it sends.
//
// No node restarts (a paused process keeps its keys), so the seal type does
// not reach the fault: it runs once, under passphrase, as the partition test
// does.
func TestClusterFault_LeaseReadAfterLeaderChange(t *testing.T) {
	c := startFaultCluster(t, true, faultSealPassphrase)
	writer := mtlsHTTPClient(t, c.ca, faultWriteTimeout)

	for _, tc := range []struct {
		name            string
		pause, isolated bool
	}{
		{name: "isolated", isolated: true},
		{name: "paused and isolated", pause: true, isolated: true},
		{name: "paused", pause: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := c.waitSettled(t, faultRecoveryTimeout)
			_, term := c.leader(t, []int{old}, 0, faultRecoveryTimeout)
			key := fmt.Sprintf("lease-%d", term)
			before, after := faultValue(key+"-before"), faultValue(key+"-after")
			c.putAcked(t, writer, old, key, before, faultRecoveryTimeout)
			// A linearizable read through the leader both proves the value
			// is there and leaves the lease freshly held.
			if got, err := c.readLinearizable(writer, old, key); err != nil || got != before {
				t.Fatalf("read through leader node %d = %q, %v; want %q", c.nodes[old].replicaID, got, err, before)
			}

			var probe *leaseProbe
			if !tc.pause {
				probe = c.startLeaseProbe(t, old, key)
			}
			if tc.pause {
				c.signal(t, old, syscall.SIGSTOP)
			}
			if tc.isolated {
				c.isolate(t, old)
			}
			cut := time.Now()

			// The lease is what is tested here, so an election that is late,
			// or seen late, does not stop the check: the partition test
			// holds the election to its bound.
			next, nextTerm := c.successor(t, c.others(old), term, cut, faultElectionBound)
			c.putAcked(t, writer, next, key, after, faultRecoveryTimeout)
			overwritten := time.Now()
			t.Logf("leader node %d cut off in term %d; node %d elected in term %d and overwrote %s %v later",
				c.nodes[old].replicaID, term, c.nodes[next].replicaID, nextTerm, key, overwritten.Sub(cut))

			if tc.pause {
				// The readers dial while the old leader is stopped, so their
				// requests are waiting for it the moment it resumes.
				// A stopped process's kernel still accepts the connection,
				// so a reader that has dialed is waiting on the old leader's
				// TLS handshake.
				probe = c.startLeaseProbe(t, old, key)
				if !pollUntil(faultWriteTimeout, faultPollInterval, func() bool {
					return probe.dialed.Load() >= leaseReaders
				}) {
					t.Fatalf("%d of %d readers dialed stopped node %d within %v", probe.dialed.Load(), leaseReaders, c.nodes[old].replicaID, faultWriteTimeout)
				}
				c.signal(t, old, syscall.SIGCONT)
			}
			// The old leader steps down on its own (CheckQuorum) or on
			// hearing the new term, within two maximal election timeouts.
			// Only a positive observation fails that: a /status request
			// that began after the bound reported it still leads term. A
			// request sampled before the bound that answers after it is a
			// slow observer, not a violation, so polling goes on.
			// A status request that failed (a loaded runner, a node still
			// resuming) observed nothing, so such a node is polled on, up
			// to faultRecoveryTimeout, until it answers or its log shows it
			// step down. The log is needed: an isolated node cannot renew
			// its lease on the cluster seal state, and once that runs out it
			// refuses /status until the heal, which comes after this watch.
			stepDownBound := 2 * faultMaxElectionTimeout
			watch := time.Now()
			var lastOld string
			var stillLeads bool
			if !pollUntil(faultRecoveryTimeout, faultPollInterval, func() bool {
				reqStart := time.Now()
				s, err := c.dataShard(old)
				if err != nil {
					lastOld = "not observed: " + err.Error()
					return leadershipLostIn(c.nodes[old].log.String(), faultShardID, term)
				}
				lastOld = fmt.Sprintf("leader %d term %d is_leader %v, request began %v and answered %v into the watch",
					s.LeaderID, s.Term, s.IsLeader, reqStart.Sub(watch), time.Since(watch))
				if !s.IsLeader || s.Term > term {
					return true
				}
				stillLeads = leadsPastStepDownBound(watch, reqStart, stepDownBound)
				return stillLeads
			}) {
				t.Errorf("node %d was unobservable: no /status answer and no log line showed it step down from term %d within %v (last: %s)",
					c.nodes[old].replicaID, term, faultRecoveryTimeout, lastOld)
			} else if stillLeads {
				t.Errorf("node %d still leads term %d %v after the cut (observed: %s)", c.nodes[old].replicaID, term, stepDownBound, lastOld)
			}
			reads := probe.stop()

			c.heal()
			var served, stale int
			values := make(map[string]int)
			// lastBefore is how long after the cut the old value was last
			// served: the lease outliving the cut, which it may, by at most
			// the lease duration.
			var lastBefore time.Duration
			var firstRefusal error
			for _, r := range reads {
				if r.err != nil {
					if firstRefusal == nil && r.call.After(cut) {
						firstRefusal = r.err
						t.Logf("first refusal, called %v after the cut: %v", r.call.Sub(cut), r.err)
					}
					continue
				}
				served++
				values[r.value]++
				if r.value == before {
					lastBefore = max(lastBefore, r.call.Sub(cut))
				}
				if r.value == before && r.call.After(overwritten) {
					stale++
					t.Errorf("STALE READ: node %d served %q for %s, called %v after %q was acknowledged",
						c.nodes[old].replicaID, r.value, key, r.call.Sub(overwritten), after)
				}
			}
			t.Logf("%d reads through node %d: %d served (%d old, %d new; old value last called %v after the cut), %d refused or timed out, %d stale",
				len(reads), c.nodes[old].replicaID, served, values[before], values[after], lastBefore, len(reads)-served, stale)
			if len(reads) == 0 {
				t.Fatalf("no read reached node %d", c.nodes[old].replicaID)
			}

			c.waitSettled(t, faultRecoveryTimeout)
			var readErr error
			if !pollUntil(faultRecoveryTimeout, faultPollInterval, func() bool {
				var got string
				got, readErr = c.readLinearizable(writer, old, key)
				if readErr == nil && got != after {
					t.Fatalf("node %d serves %q for %s after the heal; want %q", c.nodes[old].replicaID, got, key, after)
				}
				return readErr == nil
			}) {
				t.Fatalf("node %d did not serve %s within %v of the heal: %v", c.nodes[old].replicaID, key, faultRecoveryTimeout, readErr)
			}
		})
	}
}

// leadsPastStepDownBound reports whether a /status answer that still names
// the old leader violates the step-down bound. It is judged by when its
// request began (reqStart), not when the answer arrived: a status sampled
// inside the bound but delivered after it is a slow observer, and only a
// request that began at or after watch+bound proves the node led too long.
func leadsPastStepDownBound(watch, reqStart time.Time, bound time.Duration) bool {
	return reqStart.Sub(watch) >= bound
}

// leadershipLostIn reports whether the node whose log text this is stopped
// leading shardID in term: quicraft logs "leader lost", with the shard and
// the term the node is then in, on the node that gives a shard's leadership
// up. A node that led term is in term or a later one when it does, and any
// loss before it led term is logged at an earlier one.
func leadershipLostIn(log string, shardID, term uint64) bool {
	for _, line := range strings.Split(log, "\n") {
		if !strings.Contains(line, `"leader lost"`) {
			continue
		}
		shard, at := leaderShardRE.FindStringSubmatch(line), leaderTermRE.FindStringSubmatch(line)
		if shard == nil || at == nil || shard[1] != strconv.FormatUint(shardID, 10) {
			continue
		}
		if lost, err := strconv.ParseUint(at[1], 10, 64); err == nil && lost >= term {
			return true
		}
	}
	return false
}

// signal sends sig to node i's daemon.
func (c *faultCluster) signal(t *testing.T, i int, sig syscall.Signal) {
	t.Helper()
	if err := c.nodes[i].cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal %v to node %d: %v", sig, c.nodes[i].replicaID, err)
	}
	if sig == syscall.SIGSTOP {
		// A test that fails while the node is stopped must not leave it
		// stopped for the other cleanups to wait on.
		t.Cleanup(func() { _ = c.nodes[i].cmd.Process.Signal(syscall.SIGCONT) })
	}
}

// readLinearizable reads key through node i at the linearizable level, the
// level a lease read serves.
func (c *faultCluster) readLinearizable(client *http.Client, i int, key string) (string, error) {
	resp, err := client.Get(fmt.Sprintf("https://127.0.0.1:%d/kv/%s?consistency=linearizable", c.nodes[i].adminPort, key))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", &faultStatusError{Port: c.nodes[i].adminPort, Code: resp.StatusCode, Body: string(body)}
	}
	return string(body), nil
}

// leaseRead is one read a leaseProbe issued: when it was called and what it
// returned.
type leaseRead struct {
	call  time.Time
	value string
	err   error
}

// leaseProbe is a set of clients reading one key through one node over and
// over until stopped.
type leaseProbe struct {
	done  chan struct{}
	once  sync.Once
	wg    sync.WaitGroup
	mu    sync.Mutex
	reads []leaseRead

	// dialed counts the readers' established TCP connections.
	dialed atomic.Int32
}

// startLeaseProbe starts leaseReaders clients, each on its own connection,
// reading key through node i. The probe is stopped when t ends, so a test
// that fails before stopping it does not leave its clients reading.
func (c *faultCluster) startLeaseProbe(t *testing.T, i int, key string) *leaseProbe {
	t.Helper()
	return startLeaseReaders(t,
		func() *http.Client { return mtlsHTTPClient(t, c.ca, faultWriteTimeout) },
		func(client *http.Client) (string, error) { return c.readLinearizable(client, i, key) })
}

// startLeaseReaders starts leaseReaders clients made by newClient, each
// calling read over and over. The probe is stopped when t ends.
func startLeaseReaders(t *testing.T, newClient func() *http.Client, read func(*http.Client) (string, error)) *leaseProbe {
	t.Helper()
	p := &leaseProbe{done: make(chan struct{})}
	for range leaseReaders {
		client := newClient()
		transport, ok := client.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("lease probe client transport is %T, want *http.Transport", client.Transport)
		}
		var dialer net.Dialer
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if err == nil {
				p.dialed.Add(1)
			}
			return conn, err
		}
		p.wg.Go(func() {
			for {
				select {
				case <-p.done:
					return
				default:
				}
				r := leaseRead{call: time.Now()}
				r.value, r.err = read(client)
				p.mu.Lock()
				p.reads = append(p.reads, r)
				p.mu.Unlock()
				if r.err != nil {
					select {
					case <-p.done:
						return
					case <-time.After(faultPollInterval):
					}
				}
			}
		})
	}
	// Registered after the clients, so it runs before their own cleanups.
	t.Cleanup(func() { p.stop() })
	return p
}

// stop stops the probe's clients, waits for their last reads and returns
// every read. It may be called more than once.
func (p *leaseProbe) stop() []leaseRead {
	p.once.Do(func() { close(p.done) })
	p.wg.Wait()
	return p.reads
}
