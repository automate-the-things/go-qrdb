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

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newLocalHost is a standalone node's host over eng. Over a data directory it
// commits each data feature to the directory's activation ledger before the
// feature's first write (backend.NewLocalBackendWithLedger); the start-up
// recording leaves the data features out (featuregate.StartupFeatures).
func newLocalHost(eng backend.SMAdapter, dataDir string) *backend.LocalBackend {
	if dataDir == "" {
		return backend.NewLocalBackend(eng)
	}
	return backend.NewLocalBackendWithLedger(eng, featuregate.NewDataLedger(dataDir))
}

// startFeatureGate refuses -- with *featuregate.UnsupportedFeatureError --
// to run under a cluster that has activated a feature this binary lacks.
// With a gate it then advertises this binary's features under the node's
// committed system-shard address and starts the gate; the returned closer
// withdraws the advertisement and stops the gate.
//
// Self-advertisement is a leased membership record (cluster.Advertiser),
// which some state machine types -- "memory", "disk" -- do not implement
// (they return *statemachine.ServiceNotConfiguredError{Service: "lease"},
// which the embedded transport reports as
// *transport.CapabilityUnsupportedError: see that type's own doc comment,
// "a consumer that wants to degrade gracefully ... detects it with
// errors.As"). client.StartFeatureGate's compatibility check
// (gate.CheckActivated) runs and must already have passed before
// self-advertisement is ever attempted, so a node on such a state machine
// boots and serves without advertising its own features or watching for
// newly-activated ones -- exactly as if no gate had been built at all --
// rather than exiting over an accelerator this build never required. The
// release history and the joiners' records the enrolling member writes
// (joinadvertise) are not leased on such a state machine, so the gate is
// started for release admission alone (Gate.StartAdmission): it runs the
// restart release check, records this node's release, and admits a
// system-shard member add only from an announced, adjacent release, on
// every state machine. The returned closer closes the gate.
//
// advertising reports whether the node advertises its features: false for a
// nil gate and when self-advertisement is unavailable. A node that does not
// advertise never sees a feature activate, so its start does not wait for one.
func startFeatureGate(ctx context.Context, gate *featuregate.Gate, svc *lifecycle.Node, leaders server.LeaderSource, nodeSeal cluster.SealProbe) (closer io.Closer, advertising bool, err error) {
	if gate == nil {
		err := server.WhileSystemShardSettling(ctx, leaders, "feature gate activation check", func(actx context.Context) error {
			return featuregate.CheckActivated(actx, svc.KV)
		})
		return nopCloser{}, false, err
	}
	client, err := newEmbeddedClient(svc.KV, svc.Admin, svc.MVCC, svc.Lease, svc.Watch)
	if err != nil {
		return nil, false, err
	}
	var adv *cluster.Advertiser
	// The attempt's deadline bounds the start's reads, which a leader not yet
	// committed in its term drops unanswered; the advertisement and the gate
	// it starts run on until featureGateCloser closes them.
	err = server.WhileSystemShardSettlingWrites(ctx, leaders, "feature gate start", func(actx context.Context) error {
		var serr error
		adv, serr = client.StartFeatureGate(actx, gate, svc.KV, cluster.WithAdvertiseSealProbe(nodeSeal))
		return serr
	})
	if err != nil {
		var unsupported *transport.CapabilityUnsupportedError
		if errors.As(err, &unsupported) {
			slog.Warn("feature-gate self-advertisement unavailable on this state machine; "+
				"booting without it",
				slog.String("reason", unsupported.Message))
			// The release history and the joiners' unleased records need
			// no lease, so release admission still runs.
			if err := server.WhileSystemShardSettlingWrites(ctx, leaders, "release admission start", func(actx context.Context) error {
				return gate.StartAdmission(actx, svc.KV, client.NewMembershipStoreAt(featuregate.AdvertisementPrefix))
			}); err != nil {
				return nil, false, err
			}
			return gate, false, nil
		}
		return nil, false, err
	}
	return featureGateCloser{adv: adv, gate: gate}, true, nil
}

// checkFeatureLedger refuses a data directory whose activation ledger names a
// feature this binary lacks (featuregate.CheckLedger), before any shard
// starts. On a standalone node it then records every feature this build
// supports, except the data features (featuregate.StartupFeatures), as
// activated (owner decision QR-4c Q6, ruling 1888): a single node
// has no cluster to activate a feature and uses each one from its first start
// (its feature gate is nil), so the ledger is written before any shard can
// apply an entry, and an older binary that lacks one of those features
// refuses the data directory with *featuregate.UnsupportedFeatureError
// instead of replaying entries it cannot apply. A clustered node leaves the
// ledger to its gate, which commits a feature only once the cluster decides.
func checkFeatureLedger(dataDir string, standalone bool) error {
	if err := featuregate.CheckLedger(dataDir); err != nil {
		return err
	}
	if !standalone {
		return nil
	}
	return featuregate.RecordCommitted(dataDir, featuregate.StartupFeatures()...)
}

// withdrawFeatures withdraws this node's feature advertisement and stops the
// gate while the host and services are still up, so the lease is revoked at
// once rather than left to expire. Shutdown and the migration recycle call it
// before tearing the data plane down; closing again later is a no-op.
func withdrawFeatures(gateCloser io.Closer) {
	if err := closeWithin(gateCloser, shutdownWithdrawBudget); err != nil {
		slog.Error("feature advertisement withdrawal failed", slog.Any("error", err))
	}
}

// shutdownWithdrawBudget bounds each best-effort record withdrawal a stopping
// node makes through Raft: the feature advertisement and the member record.
// A withdrawal needs a leader of the system shard, and when every node of the
// cluster is stopping at once none is elected, so without a bound each one
// waits out its whole settle budget (10 s) before the node goes on to close.
// A withdrawal the bound cuts off costs no data: the record sits on a lease
// the stopped refresh loop no longer renews, and peers drop it when that lease
// expires (cluster.DefaultLeaseTTL, 10 s) instead of at once.
const shutdownWithdrawBudget = 2 * time.Second

// contextCloser is a closer whose close can be bounded by a context.
type contextCloser interface {
	CloseContext(ctx context.Context) error
}

// closeWithin closes c, bounding the close by d when c takes a context.
func closeWithin(c io.Closer, d time.Duration) error {
	cc, ok := c.(contextCloser)
	if !ok {
		return c.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return cc.CloseContext(ctx)
}

// featureGateCloser withdraws the advertisement, then stops the gate. Both
// halves are idempotent, so a second Close is a no-op.
type featureGateCloser struct {
	adv  *cluster.Advertiser
	gate *featuregate.Gate
}

func (c featureGateCloser) Close() error {
	return c.CloseContext(context.Background())
}

// CloseContext is Close with the advertisement's withdrawal bounded by ctx;
// the gate stops whatever the withdrawal returns.
func (c featureGateCloser) CloseContext(ctx context.Context) error {
	err := c.adv.CloseContext(ctx)
	if gerr := c.gate.Close(); err == nil {
		err = gerr
	}
	return err
}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }
