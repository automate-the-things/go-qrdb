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

package sdk

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// StartFeatureGate brings a node's feature gate up over this client's
// system store. It first refuses -- with *featuregate.UnsupportedFeatureError,
// before advertising anything -- when the cluster has activated a feature this
// binary lacks, and with the restart release check's refusal
// (gate.EnforceRelease, a *release.GapError for a skipped release) before
// advertising anything; then it advertises this binary's features under a lease
// (featuregate.AdvertisementPrefix, keyed by the node's system replica ID
// and carrying its committed raft address, gate.AdvertisedSelf) and starts
// gate.
//
// ctx bounds the start only, so a caller can give each attempt a deadline:
// a linearizable read the leader drops is never answered, and without one
// the start would wait for it forever. The advertisement and the gate both
// run on past ctx until they are closed.
//
// The returned Advertiser keeps the advertisement alive; closing it
// withdraws the advertisement. Close gate separately. opts configure the
// advertiser; a composer passes cluster.WithAdvertiseSealProbe so nothing is
// proposed while the node barrier is sealed.
func (c *Client) StartFeatureGate(ctx context.Context, gate *featuregate.Gate, activations featuregate.ActivationKV, opts ...cluster.AdvertiseOption) (*cluster.Advertiser, error) {
	if err := gate.CheckActivated(ctx, activations); err != nil {
		return nil, err
	}
	// Release admission comes before the advertisement: a restart the
	// release check refuses must never publish its features, or another
	// node's gate could count them toward an activation, which is
	// permanent. gate.Start repeats the check; a release it accepted here
	// is already on record, so the repeat writes nothing.
	if err := gate.EnforceRelease(ctx, activations); err != nil {
		return nil, err
	}
	self, err := gate.AdvertisedSelf()
	if err != nil {
		return nil, err
	}
	adv, err := cluster.NewAdvertiser(
		c.NewMembershipStoreAt(featuregate.AdvertisementPrefix),
		cluster.Member{NodeID: self.ReplicaID, Address: self.Address, Features: featuregate.SupportedNames(), ReleaseVersion: release.Version()},
		cluster.AdvertiseConfig{},
		append([]cluster.AdvertiseOption{cluster.WithAdvertiseSettler(settleRegistration)}, opts...)...,
	)
	if err != nil {
		return nil, err
	}
	// The advertiser keeps the context it starts on for its whole life, so
	// it gets one detached from ctx that ctx still cancels until it has
	// started: ctx bounds the registration and not the keepalive.
	life, stop := context.WithCancel(context.WithoutCancel(ctx))
	bound := context.AfterFunc(ctx, stop)
	err = adv.Start(life)
	if !bound() && err == nil {
		_ = adv.Close()
		err = ctx.Err()
	}
	if err != nil {
		stop()
		return nil, err
	}
	// The gate follows the feature advertisements and, for a node that
	// joins through dynamic membership before it can advertise, the member
	// registrations, which carry the features the joining binary declares.
	if err := gate.Start(ctx, activations,
		c.NewMembershipStoreAt(featuregate.AdvertisementPrefix),
		c.NewMembershipStore()); err != nil {
		_ = adv.Close()
		return nil, err
	}
	return adv, nil
}
