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

package node

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// featureGateRetryInterval paces startFeatureGate's attempts while the
// system shard has no leader or its ReadIndex is still warming up.
const featureGateRetryInterval = 200 * time.Millisecond

// leaderReporter is the slice of the host startFeatureGate polls.
type leaderReporter interface {
	LeaderID(shardID uint64) (uint64, bool, error)
}

// startFeatureGate brings the node's feature gate up in the background: once
// the system shard has a leader it checks the cluster's activated features,
// advertises this binary's, and starts the gate. It runs in the background
// because a clustered node is built before its peers, and waiting here for a
// quorum would deadlock a cluster whose members start one after another.
// Until it succeeds the gate enables guarded writes only for groups whose
// every replica is this node, so a mixed group is never sent one.
//
// A cluster that has activated a feature this binary lacks is logged as an
// error and the gate is left down: this node never advertises, so no group
// holding it is ever enabled by a gate that is not already activated.
func (n *Node) startFeatureGate(host leaderReporter, activations featuregate.ActivationKV) {
	gate := n.featureGate
	client := n.featureClient.Load()
	if gate == nil || client == nil || activations == nil {
		// No check can ever run, so a pending release admission would keep
		// the node closed for good: open it and say so.
		if n.releasePending.Swap(false) {
			n.featureLogger().Warn("feature gate: release admission cannot run on this node; " +
				"serving without the restart release check")
		}
		return
	}
	ctx := n.background()
	n.featureWG.Add(1)
	go func() {
		defer n.featureWG.Done()
		// leaseless is set once the state machine is found to have no
		// leases: the advertisement, and so Gate.Start, cannot run, but
		// release admission runs from the release history and the joiners'
		// unleased records, which need no lease (as the daemon does).
		leaseless := false
		for ctx.Err() == nil {
			if _, ok, err := host.LeaderID(shard.ShardKV); err == nil && ok {
				// The attempt's deadline bounds the start's reads, which a
				// leader not yet committed in its term drops unanswered.
				actx, cancel := context.WithTimeout(ctx, server.StartupReadAttemptTimeout)
				var adv *cluster.Advertiser
				if !leaseless {
					adv, err = client.StartFeatureGate(actx, gate, activations, cluster.WithAdvertiseSealProbe(n))
					var unsupported *transport.CapabilityUnsupportedError
					if errors.As(err, &unsupported) {
						n.featureLogger().Warn("feature-gate self-advertisement unavailable on this state machine; "+
							"enforcing the release history without it", slog.String("reason", unsupported.Message))
						leaseless = true
					}
				}
				if leaseless {
					err = gate.StartAdmission(actx, activations, client.NewMembershipStoreAt(featuregate.AdvertisementPrefix))
				}
				cancel()
				if err == nil {
					if adv != nil {
						n.featureAdv.Store(adv)
					}
					// Admitted: open the data plane (SPEC rolling upgrades
					// clause (3)). A refusal below leaves it closed and
					// quarantine takes over.
					n.releasePending.Store(false)
					return
				}
				if featureGateRefused(err) {
					n.featureLogger().Error("feature gate: this binary cannot run in this cluster; "+
						"quarantining the node", slog.Any("error", err))
					n.quarantine(host, err)
					return
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(featureGateRetryInterval):
			}
		}
	}()
}

// nodeRefusal boxes the terminal release refusal kept by Node.quarantine.
type nodeRefusal struct{ err error }

// hostCloser is the part of the Raft host the quarantine closes.
type hostCloser interface{ Close() error }

// quarantine takes a node the release check refused off the cluster, the
// embedded equivalent of the daemon exiting on the same refusal (SPEC
// rolling upgrades clause (3)): it keeps the refusal, withdraws the member
// record and the feature advertisement, and closes the Raft host so the node
// no longer votes, replicates or serves. The node's seal probe
// (refusalProbe) then refuses every data-plane call, and every open stream
// subscribed to the node's cluster seal registry -- watches, etcd watch and
// keep-alive streams, SQL sessions, on every transport -- ends with the
// refusal as its terminal cause. The gate closes before the streams end, as
// a seal's does: a stream that subscribes after EndAll is refused by its
// re-check (embedded: the probe; listeners: the registry's node refusal).
// Node.Close stays safe afterwards: Host.Close is idempotent and the
// advertisers are swapped out.
func (n *Node) quarantine(host leaderReporter, err error) {
	n.refusal.Store(&nodeRefusal{err: err})
	if adv := n.memberAdv.Swap(nil); adv != nil {
		_ = adv.Close()
	}
	if adv := n.featureAdv.Swap(nil); adv != nil {
		_ = adv.Close()
	}
	if c, ok := host.(hostCloser); ok {
		if cerr := c.Close(); cerr != nil {
			n.featureLogger().Error("feature gate: closing the refused node's Raft host", slog.Any("error", cerr))
		}
	}
	if n.clusterSeal != nil {
		n.clusterSeal.Streams().EndAll(err)
	}
}

// Refusal returns the release refusal that quarantined this node, or nil.
// While it is non-nil the node takes no part in Raft and serves nothing.
func (n *Node) Refusal() error {
	if r := n.refusal.Load(); r != nil {
		return r.err
	}
	return nil
}

// refusalProbe wraps the node's seal probe so a quarantined node reports
// itself sealed and the embedded transport refuses every data-plane call.
func (n *Node) refusalProbe(inners ...embedded.SealProbe) quarantineProbe {
	p := quarantineProbe{n: n}
	for _, inner := range inners {
		if inner != nil {
			p.inners = append(p.inners, inner)
		}
	}
	return p
}

// quarantineProbe is the seal probe returned by Node.refusalProbe.
type quarantineProbe struct {
	n      *Node
	inners []embedded.SealProbe
}

// embeddedSealProbe is the seal probe the node's embedded client reads: the
// refusal-wrapped node seal (barrier and cluster seal) when the seal is
// enabled, Node.Refusal alone on a seal-disabled node (barrier nil); on a
// clustered node it stays closed until the restart release check admits
// the node (see SealState). The
// inner probe is built only from a non-nil barrier, so a typed-nil barrier
// never reaches the interface.
func (n *Node) embeddedSealProbe(barrier *seal.StorageBarrier) quarantineProbe {
	var inner embedded.SealProbe
	if barrier != nil {
		var cs server.ClusterSeal
		if n.clusterSeal != nil {
			cs = n.clusterSeal
		}
		inner = server.NodeSealProbe(barrier, cs)
	}
	return n.refusalProbe(inner)
}

// listenerSealProbe is the sealed-window probe the node hands its network
// listeners (REST, gRPC, QUIC, unix, MCP): the refusal-wrapped barrier, or
// Node.Refusal alone on a seal-disabled node, so a quarantined node refuses
// on every listener, and a clustered node not yet admitted by the restart
// release check refuses on every listener with the retryable refusal (see
// SealState). The server wraps it with the cluster seal afterwards. The
// node's internal feature client carries no seal probe, so the check
// itself still runs.
func (n *Node) listenerSealProbe(barrier *seal.StorageBarrier, caller embedded.SealProbe) quarantineProbe {
	var local embedded.SealProbe
	if barrier != nil {
		local = barrier
	}
	return n.refusalProbe(local, caller)
}

// sealStateProbe is the two-valued seal sample the transport gates read
// (pkg/api/sealedwindow.StateProbe, matched structurally so the lean
// standalone embedder keeps no sdk/go/node -> pkg/api/sealedwindow edge).
type sealStateProbe interface {
	SealState() (sealed, unconfirmed bool)
}

// SealState implements the transport gates' two-valued seal probe. A
// quarantined node is sealed (terminal); a clustered node the restart
// release check has not yet admitted (Node.releasePending) is sealed and
// unconfirmed, the retryable refusal of an unconfirmed cluster seal, so no
// caller reads or writes before the check (SPEC rolling upgrades clause
// (3)); otherwise the inner probe decides, and a nil inner one is open.
func (p quarantineProbe) SealState() (sealed, unconfirmed bool) {
	if p.n.Refusal() != nil {
		return true, false
	}
	if p.n.releasePending.Load() {
		return true, true
	}
	// Every inner probe (the node's storage barrier, an embedder's own
	// probe) can close the window on its own: a confirmed seal from any
	// wins over an unconfirmed one.
	for _, inner := range p.inners {
		s, u := inner.IsSealed(), false
		if sp, ok := inner.(sealStateProbe); ok {
			s, u = sp.SealState()
		}
		if s && !u {
			return true, false
		}
		if s {
			sealed, unconfirmed = true, true
		}
	}
	return sealed, unconfirmed
}

// IsSealed implements embedded.SealProbe.
func (p quarantineProbe) IsSealed() bool {
	sealed, _ := p.SealState()
	return sealed
}

// featureLogger is the node's logger, or the default one.
func (n *Node) featureLogger() *slog.Logger {
	if n.logger == nil {
		return slog.Default()
	}
	return n.logger
}

// featureGateRefused reports whether a feature gate start failed because
// this binary cannot run in the cluster -- an activated feature it lacks
// (*featuregate.UnsupportedFeatureError), or a committed member restarted
// across a release gap (*release.GapError). Neither passes on a retry, so
// startFeatureGate stops and leaves the refusal, which the gate keeps in
// Gate.Refusal, to the node's health. Any other failure is retried.
func featureGateRefused(err error) bool {
	var unsupported *featuregate.UnsupportedFeatureError
	var gap *release.GapError
	return errors.As(err, &unsupported) || errors.As(err, &gap)
}

// stopFeatureGate waits out startFeatureGate -- Close cancels its context
// first -- then withdraws the advertisement and stops the gate.
func (n *Node) stopFeatureGate() error {
	n.featureWG.Wait()
	var err error
	if adv := n.featureAdv.Swap(nil); adv != nil {
		err = adv.Close()
	}
	if n.featureGate != nil {
		if gerr := n.featureGate.Close(); err == nil {
			err = gerr
		}
	}
	return err
}

// newConnectedEmbeddedClient builds and connects an in-process client over
// svcNode with opts.
func newConnectedEmbeddedClient(ctx context.Context, svcNode *lifecycle.Node, opts []embedded.Option) (*sdk.Client, error) {
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	if err != nil {
		return nil, &ClientCreateError{Err: err}
	}
	client, err := sdk.NewClient(tp)
	if err != nil {
		return nil, &ClientCreateError{Err: err}
	}
	if err := client.Connect(ctx); err != nil {
		_ = client.Close()
		return nil, &ClientCreateError{Err: err}
	}
	return client, nil
}

// closeFeatureClient retracts and closes the feature gate's client.
func (n *Node) closeFeatureClient() {
	if client := n.featureClient.Swap(nil); client != nil {
		_ = client.Close()
	}
}
