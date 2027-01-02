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

package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// PendingUserTTLRequired returns the activation check user.WithPendingTTLGate
// takes on host. A nil host, or a standalone node, which is its own whole
// cluster, gets nil: the TTL is active from the first start. A clustered node
// waits for featuregate.PendingUserTTL, judged cluster-wide, because a member
// that predates it drops PendingExpiresAt and ExpiryClaim when it rewrites a
// user record. A clustered host that gates no features cannot tell, so the
// TTL stays refused on it.
func PendingUserTTLRequired(host service.Host) func() error {
	return storedFormRequired(host, featuregate.PendingUserTTL)
}

// storedFormRequired returns the activation check of f, a feature that changes
// what is stored, on host: nil for a nil or standalone host, which is its own
// whole cluster; otherwise f active cluster-wide. Unlike featureRequired it
// always refuses on a clustered host that gates nothing.
func storedFormRequired(host service.Host, f feature.Feature) func() error {
	if host == nil || standaloneHost(host) {
		return nil
	}
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return func() error { return &feature.NotActiveError{Feature: f} }
	}
	return func() error {
		if gated.FeatureEnabled(0, f) {
			return nil
		}
		return &feature.NotActiveError{Feature: f}
	}
}
