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
	"errors"
	"testing"
	"time"
)

// TestLeadsPastStepDownBound checks the lease test's step-down judgement:
// a still-leading answer counts only when its request began past the bound.
func TestLeadsPastStepDownBound(t *testing.T) {
	watch := time.Unix(1_000, 0)
	const bound = 8 * time.Second
	for _, tc := range []struct {
		name     string
		reqStart time.Duration
		want     bool
	}{
		{name: "began before the bound, answered after it", reqStart: 7900 * time.Millisecond, want: false},
		{name: "began at the watch", reqStart: 0, want: false},
		{name: "began at the bound", reqStart: bound, want: true},
		{name: "began after the bound", reqStart: 8100 * time.Millisecond, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := leadsPastStepDownBound(watch, watch.Add(tc.reqStart), bound); got != tc.want {
				t.Errorf("leadsPastStepDownBound(request began %v into the watch, bound %v) = %v; want %v",
					tc.reqStart, bound, got, tc.want)
			}
		})
	}
}

// TestLeadershipLostIn checks the log evidence the lease test takes for a
// step-down it cannot read from /status.
func TestLeadershipLostIn(t *testing.T) {
	const shard, term = 1, 4
	for _, tc := range []struct {
		name string
		log  string
		want bool
	}{
		{name: "lost its quorum in the term it led", want: true,
			log: `time=t level=INFO msg="leader lost" shard=1 replica=1 new_leader=0 term=4`},
		{name: "heard of a later term", want: true,
			log: `time=t level=INFO msg="leader lost" shard=1 replica=1 new_leader=2 term=5`},
		{name: "logged as JSON", want: true,
			log: `{"msg":"leader lost","shard":1,"replica":1,"new_leader":0,"term":4}`},
		{name: "after an earlier loss and other lines", want: true,
			log: "msg=\"leader lost\" shard=1 term=2\nmsg=\"became leader\" shard=1 term=4\nmsg=\"leader lost\" shard=1 term=4\n"},
		{name: "empty log", log: ""},
		{name: "only an earlier leadership was lost",
			log: "msg=\"leader lost\" shard=1 term=3\nmsg=\"became leader\" shard=1 term=4\n"},
		{name: "another shard", log: `msg="leader lost" shard=11 replica=1 new_leader=0 term=4`},
		{name: "a campaign, not a loss", log: `msg="campaign launched" shard=1 replica=1 term=4`},
		{name: "no term", log: `msg="leader lost" shard=1 replica=1`},
		{name: "no shard", log: `msg="leader lost" replica=1 term=4`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := leadershipLostIn(tc.log, shard, term); got != tc.want {
				t.Errorf("leadershipLostIn(%q, %d, %d) = %v; want %v", tc.log, shard, term, got, tc.want)
			}
		})
	}
}

// statusStep is one scripted /status answer for awaitElection.
type statusStep struct {
	shard faultShard
	err   error
	delay time.Duration // fake time the request spends before it answers
}

// slowly makes step answer only after d of fake time inside the request.
func slowly(d time.Duration, step statusStep) statusStep {
	step.delay = d
	return step
}

func follows(leader, term uint64) statusStep {
	return statusStep{shard: faultShard{LeaderID: leader, Term: term}}
}

func leads(term uint64) statusStep {
	return statusStep{shard: faultShard{IsLeader: true, Term: term}}
}

func unanswered() statusStep {
	return statusStep{err: errors.New("connection refused")}
}

// TestAwaitElection drives the election-bound decision with scripted status
// sweeps and a fake clock: each clock read advances it a millisecond and each
// poll retry advances it by the poll interval, so no sleeps and no cluster.
func TestAwaitElection(t *testing.T) {
	since := time.Unix(1_000, 0)
	const (
		bound     = 8 * time.Second
		interval  = 5 * time.Second
		afterTerm = 4
	)
	among := []int{0, 1, 2}
	for _, tc := range []struct {
		name       string
		start      time.Duration // clock offset from since at the first sweep
		waitPast   bool          // a full non-leader sweep past the bound does not end the wait
		maxSweeps  int           // poll gives up after this many sweeps
		sweeps     [][]statusStep
		want       electionOutcome
		wantLeader int
		wantTerm   uint64
	}{
		{
			name: "every node answers non-leader past the bound", start: bound, maxSweeps: 5,
			sweeps: [][]statusStep{{follows(0, 4), follows(0, 4), follows(0, 4)}},
			want:   electionOverBound, wantLeader: -1,
		},
		{
			name: "a failed request past the bound retries, then a full sweep is over the bound", start: bound, maxSweeps: 5,
			sweeps: [][]statusStep{
				{follows(0, 4), unanswered(), follows(0, 4)},
				{follows(0, 4), follows(0, 4), follows(0, 4)},
			},
			want: electionOverBound, wantLeader: -1,
		},
		{
			name: "a failed sweep, then a node leads a later term", start: 0, maxSweeps: 5,
			sweeps: [][]statusStep{
				{unanswered(), follows(0, 4), follows(0, 4)},
				{follows(0, 4), leads(5)},
			},
			want: electionElected, wantLeader: 1, wantTerm: 5,
		},
		{
			name: "failed sweeps past the bound, then the first leader is requested after it", start: 0, maxSweeps: 5,
			sweeps: [][]statusStep{
				{unanswered(), follows(0, 4), follows(0, 4)},
				{follows(0, 4), unanswered(), follows(0, 4)},
				{follows(0, 4), leads(5)},
			},
			want: electionSeenLate, wantLeader: 1, wantTerm: 5,
		},
		{
			// The first sweep reads the clock once, then node 0's request
			// starts and answers on the next two reads: start bound-4ms
			// puts the answer at bound-1ms.
			name: "a leader answered just before the bound is elected", start: bound - 4*time.Millisecond, maxSweeps: 5,
			sweeps: [][]statusStep{{leads(5)}},
			want:   electionElected, wantLeader: 0, wantTerm: 5,
		},
		{
			name: "a leader answered exactly at the bound is seen late", start: bound - 3*time.Millisecond, maxSweeps: 5,
			sweeps: [][]statusStep{{leads(5)}},
			want:   electionSeenLate, wantLeader: 0, wantTerm: 5,
		},
		{
			// The request begins 100ms before the bound and waits inside
			// status until a node is newly elected 500ms past it: begun
			// in time, it shows nothing about an election within the bound.
			name: "a request begun before the bound that answers a new leader past it is seen late", start: bound - 102*time.Millisecond, maxSweeps: 5,
			sweeps: [][]statusStep{{slowly(600*time.Millisecond, leads(5))}},
			want:   electionSeenLate, wantLeader: 0, wantTerm: 5,
		},
		{
			name: "a slow request that still answers a leader before the bound is elected", start: bound - 702*time.Millisecond, maxSweeps: 5,
			sweeps: [][]statusStep{{slowly(600*time.Millisecond, leads(5))}},
			want:   electionElected, wantLeader: 0, wantTerm: 5,
		},
		{
			name: "a leader in a term not after afterTerm does not count", start: bound, maxSweeps: 5,
			sweeps: [][]statusStep{{follows(2, 4), follows(2, 4), leads(4)}},
			want:   electionOverBound, wantLeader: -1,
		},
		{
			name: "full non-leader sweeps before the bound retry until one begins past it", start: 0, maxSweeps: 5,
			sweeps: [][]statusStep{
				{follows(0, 4), follows(0, 4), follows(0, 4)},
				{follows(0, 4), follows(0, 4), follows(0, 4)},
				{follows(0, 4), follows(0, 4), follows(0, 4)},
			},
			want: electionOverBound, wantLeader: -1,
		},
		{
			name: "a full non-leader sweep before the bound is not over it", start: 0, maxSweeps: 1,
			sweeps: [][]statusStep{{follows(0, 4), follows(0, 4), follows(0, 4)}},
			want:   electionUnobservable, wantLeader: -1,
		},
		{
			name: "every sweep has a failed request until poll gives up", start: bound, maxSweeps: 3,
			sweeps: [][]statusStep{
				{unanswered(), follows(0, 4), follows(0, 4)},
				{follows(0, 4), unanswered(), follows(0, 4)},
				{follows(0, 4), follows(0, 4), unanswered()},
			},
			want: electionUnobservable, wantLeader: -1,
		},
		{
			name: "waiting past the bound, full non-leader sweeps go on until a node leads", waitPast: true, start: bound, maxSweeps: 5,
			sweeps: [][]statusStep{
				{follows(0, 4), follows(0, 4), follows(0, 4)},
				{follows(0, 5), follows(0, 5), follows(0, 4)},
				{follows(0, 6), follows(0, 6), leads(7)},
			},
			want: electionSeenLate, wantLeader: 2, wantTerm: 7,
		},
		{
			name: "waiting past the bound, a leader answered before it is elected", waitPast: true, start: 0, maxSweeps: 5,
			sweeps: [][]statusStep{{follows(0, 4), leads(5)}},
			want:   electionElected, wantLeader: 1, wantTerm: 5,
		},
		{
			name: "waiting past the bound, no node ever leads a later term", waitPast: true, start: bound, maxSweeps: 2,
			sweeps: [][]statusStep{
				{follows(0, 4), follows(0, 4), leads(4)},
				{follows(0, 4), follows(0, 4), leads(4)},
			},
			want: electionUnobservable, wantLeader: -1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := since.Add(tc.start)
			now := func() time.Time {
				clock = clock.Add(time.Millisecond)
				return clock
			}
			var script []statusStep
			var wantNodes []int
			for _, sweep := range tc.sweeps {
				script = append(script, sweep...)
				wantNodes = append(wantNodes, among[:len(sweep)]...)
			}
			calls := 0
			status := func(i int) (faultShard, error) {
				if calls >= len(script) {
					t.Fatalf("status(%d) call %d past the %d scripted answers", i, calls, len(script))
				}
				if i != wantNodes[calls] {
					t.Fatalf("status call %d asked node %d; want node %d", calls, i, wantNodes[calls])
				}
				step := script[calls]
				calls++
				clock = clock.Add(step.delay)
				return step.shard, step.err
			}
			sweeps := 0
			poll := func(cond func() bool) bool {
				for sweeps < tc.maxSweeps {
					sweeps++
					if cond() {
						return true
					}
					clock = clock.Add(interval)
				}
				return false
			}
			r := awaitElection(among, afterTerm, since, bound, !tc.waitPast,
				func(i int) uint64 { return uint64(10 + i) }, status, now, poll)
			if r.outcome != tc.want || r.leader != tc.wantLeader || r.term != tc.wantTerm {
				t.Fatalf("awaitElection = outcome %d leader %d term %d (last: %s); want outcome %d leader %d term %d",
					r.outcome, r.leader, r.term, r.last, tc.want, tc.wantLeader, tc.wantTerm)
			}
			if sweeps != len(tc.sweeps) || calls != len(script) {
				t.Fatalf("awaitElection ran %d sweeps and %d status calls; want %d and %d",
					sweeps, calls, len(tc.sweeps), len(script))
			}
			if r.last == "" {
				t.Fatalf("awaitElection left no last observation")
			}
		})
	}
}

// TestAwaitElectionHistory checks what a late election leaves in the log: one
// line for each change of a node's answer, not one per sweep, with the times
// that tell a late election from a late answer.
func TestAwaitElectionHistory(t *testing.T) {
	since := time.Unix(1_000, 0)
	clock := since
	script := []statusStep{
		follows(0, 4), unanswered(),
		follows(0, 4), unanswered(),
		follows(0, 6), slowly(9*time.Second, leads(7)),
	}
	calls := 0
	r := awaitElection([]int{0, 1}, 4, since, 8*time.Second, false,
		func(i int) uint64 { return uint64(10 + i) },
		func(int) (faultShard, error) {
			step := script[calls]
			calls++
			clock = clock.Add(step.delay)
			return step.shard, step.err
		},
		func() time.Time { return clock },
		func(cond func() bool) bool {
			for calls < len(script) {
				if cond() {
					return true
				}
				clock = clock.Add(time.Second)
			}
			return false
		})
	if r.outcome != electionSeenLate || r.leader != 1 || r.term != 7 {
		t.Fatalf("awaitElection = outcome %d leader %d term %d; want seen late, leader 1, term 7", r.outcome, r.leader, r.term)
	}
	const want = "cut at 1970-01-01T00:16:40.000Z; slowest status request 9s; answers after the cut:" +
		"\n\tnode 10: leader 0 term 4 is_leader false (asked at 0s, answered at 0s)" +
		"\n\tnode 11: not observed (asked at 0s, answered at 0s)" +
		"\n\tnode 10: leader 0 term 6 is_leader false (asked at 2s, answered at 2s)" +
		"\n\tnode 11: leader 0 term 7 is_leader true (asked at 2s, answered at 11s)"
	if got := r.history(since); got != want {
		t.Errorf("history =\n%s\nwant\n%s", got, want)
	}
}
