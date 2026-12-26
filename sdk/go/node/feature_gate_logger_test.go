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

//go:build !integration

package node

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch/syncwatchtest"
)

// gateMessages returns the feature gate's messages in log.
func gateMessages(log *syncwatchtest.Log) []string {
	var out []string
	for _, r := range log.Records() {
		if strings.HasPrefix(r.Message, "feature gate: ") {
			out = append(out, r.Message)
		}
	}
	return out
}

// bootGatedPair boots a two-replica cluster, whose nodes have a transport and
// so a feature gate, each with opts(i) on top of its Raft certificate.
func bootGatedPair(t *testing.T, sealed bool, opts func(i int) []NodeOption) []*Node {
	t.Helper()
	ca, replicas := newFormationReplicas(t, 2)
	caPEM := mustReadCAPEM(t, ca)
	members := map[uint64]string{}
	for _, r := range replicas {
		members[r.id] = r.addr
	}
	nodes := make([]*Node, len(replicas))
	errs := make([]error, len(replicas))
	var wg sync.WaitGroup
	for i, r := range replicas {
		cfg := formationConfig(t, r, peerIdentitySpecs(t, r.id, replicas))
		if sealed {
			sealClustered(cfg)
		}
		nodeOpts := append(opts(i), WithRaftMTLS(&RaftMTLSConfig{CACert: caPEM, Cert: r.cert.CertPEM, Key: r.cert.KeyPEM}))
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			nodes[i], errs[i] = NewClusteredNode(ctx, cfg, members, nil, nodeOpts...)
			if errs[i] == nil && sealed {
				errs[i] = nodes[i].Unseal(ctx, seal.MustCredentials(ctx, []byte("feature-gate-logger-test")))
			}
		}()
	}
	wg.Wait()
	for _, n := range nodes {
		if n != nil {
			t.Cleanup(func() { _ = n.Close() })
		}
	}
	require.NoError(t, errors.Join(errs...))
	for _, n := range nodes {
		require.NotNil(t, n.featureGate, "a node with a transport has a gate")
	}
	return nodes
}

// TestClusteredNode_FeatureGateLogsToTheNodeLogger: on both clustered start
// paths the feature gate logs to the logger given by WithLogger and nothing
// to slog.Default(); with no logger given it logs to slog.Default(). The
// messages are those a forming cluster logs as it activates its features.
func TestClusteredNode_FeatureGateLogsToTheNodeLogger(t *testing.T) {
	for _, c := range []struct {
		name        string
		sealed, own bool
	}{
		{"seal disabled, node logger", false, true},
		{"seal disabled, default logger", false, false},
		{"sealed, node logger", true, true},
		{"sealed, default logger", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			defaultLog := syncwatchtest.NewLog()
			prev := slog.Default()
			slog.SetDefault(defaultLog.Logger())
			t.Cleanup(func() { slog.SetDefault(prev) })

			nodeLogs := []*syncwatchtest.Log{syncwatchtest.NewLog(), syncwatchtest.NewLog()}
			nodes := bootGatedPair(t, c.sealed, func(i int) []NodeOption {
				if !c.own {
					return nil
				}
				return []NodeOption{WithLogger(nodeLogs[i].Logger())}
			})

			// A message in either place ends the wait, so a gate that logs to
			// the wrong logger fails at once and not at the end of the budget.
			require.Eventually(t, func() bool {
				return len(gateMessages(defaultLog)) > 0 ||
					(len(gateMessages(nodeLogs[0])) > 0 && len(gateMessages(nodeLogs[1])) > 0)
			}, clusterFormationBudget, clusterPollInterval, "the gates logged nothing")
			// Close ends the gates, so no message can follow the check.
			var wg sync.WaitGroup
			for _, n := range nodes {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_ = n.Close()
				}()
			}
			wg.Wait()
			if !c.own {
				require.NotEmpty(t, gateMessages(defaultLog))
				return
			}
			require.Empty(t, gateMessages(defaultLog), "a node given a logger must not log to slog.Default()")
			for i, log := range nodeLogs {
				require.NotEmpty(t, gateMessages(log), "node %d", i+1)
			}
		})
	}
}

// TestClusteredNode_NoTransportHasNoFeatureGate: on both clustered start
// paths a node with no transport has no gate.
func TestClusteredNode_NoTransportHasNoFeatureGate(t *testing.T) {
	for name, sealed := range map[string]bool{"seal disabled": false, "sealed": true} {
		t.Run(name, func(t *testing.T) {
			n, _ := singleMemberClustered(t, sealed)
			require.Nil(t, n.featureGate)
		})
	}
}
