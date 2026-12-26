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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestStrictIsolationRequired_FollowsTheHost pins the strict-isolation
// activation check: always a check (never nil), open on a standalone host
// and on a cluster that activated the feature, and a cluster-wide
// NotActiveError on no host and on a cluster that has not.
func TestStrictIsolationRequired_FollowsTheHost(t *testing.T) {
	cases := map[string]struct {
		host   service.Host
		active bool
		// missing is the feature the refusal names when not active.
		missing feature.Feature
	}{
		"standalone": {host: newStandaloneHost(), active: true},
		"no host":    {host: nil, missing: featuregate.StrictIsolation},
		"not active": {host: gatedHost{enabled: map[feature.Feature]bool{featuregate.PerNodeBarrierKeys: true}}, missing: featuregate.StrictIsolation},
		"guarded-writes active, strict-isolation not": {
			host:    gatedHost{enabled: map[feature.Feature]bool{featuregate.GuardedWrites: true}},
			missing: featuregate.StrictIsolation,
		},
		// A tightening committed while a group may still propose its guards
		// unguarded leaves in-flight shared-store and audit writes with only
		// the propose-time recheck: refused until guarded-writes is active.
		"strict-isolation active, guarded-writes not": {
			host:    gatedHost{enabled: map[feature.Feature]bool{featuregate.StrictIsolation: true}},
			missing: featuregate.GuardedWrites,
		},
		"activated": {
			host:   gatedHost{enabled: map[feature.Feature]bool{featuregate.StrictIsolation: true, featuregate.GuardedWrites: true}},
			active: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			check := strictIsolationRequired(tc.host)
			if check == nil {
				t.Fatal("strictIsolationRequired = nil; the tenant service reads a nil check as not active")
			}
			err := check()
			if tc.active {
				if err != nil {
					t.Fatalf("strictIsolationRequired()() = %v, want nil", err)
				}
				return
			}
			var notActive *feature.NotActiveError
			if !errors.As(err, &notActive) || notActive.Feature != tc.missing || notActive.ShardID != 0 {
				t.Fatalf("strictIsolationRequired()() = %v, want cluster-wide NotActiveError(%s)", err, tc.missing)
			}
		})
	}
}
