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

package server

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// joinAdvertiser returns the advertiser of the HTTPS join route over the
// server's stores, which reads the system shard's committed members where the
// admin service has a membership. It is nil for a server without a store to
// write to.
func (s *Server) joinAdvertiser() *joinadvertise.Advertiser {
	a := joinadvertise.New(s.opts.leaseSvc, s.opts.mvccSvc, s.kvSvc,
		featuregate.SupportedNames(), featuregate.AdvertisementPrefix,
		featuregate.ActivatedFeatures, featuregate.RecordedFeatures, featuregate.RecordTold, s.opts.txSvc)
	members := service.CommittedMembers(s.adminSvc)
	if a == nil || members == nil {
		return a
	}
	return a.WithMembers(func(ctx context.Context) (*memberidentity.Membership, error) {
		m, err := members.SyncGetShardMembership(ctx, shard.ShardKV)
		if err != nil {
			return nil, err
		}
		return cluster.MembersOf(m), nil
	})
}
