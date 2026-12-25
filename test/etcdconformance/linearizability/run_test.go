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

//go:build etcdconformance && etcdconformance_cluster && clusterproof

// Package linearizability is suite `linearizability` of the etcd conformance
// run: the cluster proof's workload, checker and evidence bundle, driven
// through the etcd listener while the leader is killed again and again.
package linearizability

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/test/clusterproof/history"
	proof "github.com/jeremyhahn/go-qrdb/test/clusterproof/linearizability"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/nemesis"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/soak"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/cluster"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/etcddial"
)

const (
	fault = "kill-leader"
	// minKills is the fewest leaders a run must kill to pass.
	minKills = 2
	// leaderTimeout bounds the wait for a leader, statusTimeout one node's
	// answer: a node still restarting must not use up the wait.
	leaderTimeout = 30 * time.Second
	statusTimeout = 3 * time.Second
)

// reign is a leader the nemesis was told to kill, and its raft term.
type reign struct {
	node string
	term uint64
}

// etcdLeader answers who leads from the etcd listeners, because the leader of
// the database's own shard is the one whose death the workload must survive.
// The rest of the cluster's answers stay the SDK's.
type etcdLeader struct {
	soak.Cluster
	cfg   cluster.Config
	nodes []soak.Node

	mu     sync.Mutex
	killed []reign
}

func (l *etcdLeader) Leader(ctx context.Context) (string, error) {
	r, err := l.find(ctx)
	if err != nil {
		return "", err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.killed = append(l.killed, r)
	return r.node, nil
}

// find asks every node until one reports itself leader. Of two that do, the
// one of the higher term leads; the other has not heard yet.
func (l *etcdLeader) find(ctx context.Context) (reign, error) {
	ctx, cancel := context.WithTimeout(ctx, leaderTimeout)
	defer cancel()
	for {
		var best reign
		var errs []error
		for i, n := range l.nodes {
			st, err := l.status(ctx, l.cfg.Endpoints[i])
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", n.Name, err))
			} else if st.Leader != 0 && st.Leader == st.Header.MemberId && st.RaftTerm > best.term {
				best = reign{n.Name, st.RaftTerm}
			}
		}
		if best.node != "" {
			return best, nil
		}
		select {
		case <-ctx.Done():
			return reign{}, fmt.Errorf("no node leads the etcd database: %w", errors.Join(append(errs, ctx.Err())...))
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (l *etcdLeader) status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error) {
	cli, err := l.cfg.Client(endpoint)
	if err != nil {
		return nil, err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	return cli.Status(ctx, endpoint)
}

// TestLinearizability_LeaderKills is leg `linearizability`: puts, gets,
// deletes and swaps through every node's etcd listener stay linearizable, and
// no acknowledged write is lost, while the database's leader is killed and
// restarted. PROOF_* configures the run as it does make cluster-proof, and
// the evidence bundle is written to PROOF_BUNDLE. A run whose kills did not
// take, or in which no write succeeded after each of them, fails.
func TestLinearizability_LeaderKills(t *testing.T) {
	cfg, err := cluster.FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	o, err := soak.LoadOptions(os.Getenv, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(o.Nodes) != len(cfg.Endpoints) {
		t.Fatalf("%d nodes and %d etcd endpoints, want one endpoint a node", len(o.Nodes), len(cfg.Endpoints))
	}
	if len(o.Nemeses) != 1 || o.Nemeses[fault] == nil {
		t.Fatalf("the run's faults are %v, want %s alone", o.Nemeses, fault)
	}

	names, etcd := make([]string, len(o.Nodes)), make(map[string]string, len(o.Nodes))
	for i, n := range o.Nodes {
		names[i], etcd[n.Address] = n.Name, cfg.Endpoints[i]
	}
	dial := etcddial.New(func(node string) (*clientv3.Client, error) { return cfg.Client(etcd[node]) })
	o.Dial = dial
	leader := &etcdLeader{Cluster: o.Cluster, cfg: cfg, nodes: o.Nodes}
	o.Cluster = leader
	o.Checkers = []history.Checker{proof.Checker{}}
	o.Progress, o.ProgressInterval = os.Stderr, 30*time.Second
	// Closer together than a soak's faults, so that a run of minutes has
	// several; each gap leaves the killed node time to rejoin.
	o.Schedule, err = nemesis.RandomSchedule(nemesis.RandomConfig{
		Seed: o.Schedule.Seed, Nodes: names, Duration: o.Duration,
		Choices: []nemesis.Choice{{Nemesis: fault, Select: nemesis.SelectAll}},
		MinGap:  20 * time.Second, MaxGap: 40 * time.Second,
		MinLength: 10 * time.Second, MaxLength: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := soak.Run(t.Context(), *o)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("bundle %s, manifest sha256 %s", res.Bundle, res.ManifestSHA256)
	checked, err := soak.Check(res.Bundle, soak.CheckOptions{Checkers: o.Checkers})
	if err != nil {
		t.Fatalf("the bundle does not check: %v", err)
	}
	if v := checked.Verdict; v.Outcome != soak.OutcomeProven {
		t.Errorf("verdict %s: %v", v.Outcome, v.Reasons)
	}

	last, err := leader.find(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	requireKills(t, res.Bundle, append(leader.killed, last))
}

// requireKills fails unless the run killed at least minKills leaders and
// writes went on after each. reigns are the leaders killed, then the one that
// leads now: a leader that died was replaced in a later term, so the terms
// must rise. The bundle's timings say when each kill completed and when the
// next write called after it was acknowledged, which must be before the next
// fault.
func requireKills(t *testing.T, bundle string, reigns []reign) {
	t.Helper()
	for i := 1; i < len(reigns); i++ {
		if a, b := reigns[i-1], reigns[i]; b.term <= a.term {
			t.Errorf("%s led in term %d and was not replaced: %s leads in term %d after it", a.node, a.term, b.node, b.term)
		}
	}
	data, err := os.ReadFile(filepath.Join(bundle, "timings.json"))
	if err != nil {
		t.Fatal(err)
	}
	var timings soak.Timings
	if err := json.Unmarshal(data, &timings); err != nil {
		t.Fatal(err)
	}
	kills := 0
	for i, w := range timings.Windows {
		if w.InjectNS < 0 {
			t.Errorf("window %d killed no leader", w.Window)
			continue
		}
		kills++
		if w.FirstAckAfterInjectNS < 0 {
			t.Errorf("window %d: no write succeeded after the kill", w.Window)
		} else if ack := w.InjectNS + w.FirstAckAfterInjectNS; i+1 < len(timings.Windows) && ack >= timings.Windows[i+1].StartNS {
			t.Errorf("windows %d and %d: no write succeeded between the kills", w.Window, timings.Windows[i+1].Window)
		}
	}
	if kills < minKills || len(reigns) != kills+1 {
		t.Errorf("%d leaders killed of the %d found, want at least %d and every one", kills, len(reigns)-1, minKills)
	}
}
