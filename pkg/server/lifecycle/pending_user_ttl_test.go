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

func TestPendingUserTTLRequired_ActiveWithoutACluster(t *testing.T) {
	if required := PendingUserTTLRequired(nil); required != nil {
		t.Fatalf("pendingUserTTLRequired(nil) = %v, want nil (active)", required())
	}
	if required := PendingUserTTLRequired(newStandaloneHost()); required != nil {
		t.Fatalf("pendingUserTTLRequired(standalone) = %v, want nil (active)", required())
	}
}

func TestPendingUserTTLRequired_RefusedOnAnUngatedCluster(t *testing.T) {
	var notActive *feature.NotActiveError
	if err := PendingUserTTLRequired(&membershipHost{})(); !errors.As(err, &notActive) || notActive.Feature != featuregate.PendingUserTTL {
		t.Fatalf("required on an ungated cluster = %v, want NotActiveError(%s)", err, featuregate.PendingUserTTL)
	}
}

func TestPendingUserTTLRequired_FollowsTheGate(t *testing.T) {
	before := gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantUndo: true}}
	var notActive *feature.NotActiveError
	if err := PendingUserTTLRequired(before)(); !errors.As(err, &notActive) || notActive.Feature != featuregate.PendingUserTTL || notActive.ShardID != 0 {
		t.Fatalf("required before activation = %v, want cluster-wide NotActiveError(%s)", err, featuregate.PendingUserTTL)
	}
	after := gatedHost{enabled: map[feature.Feature]bool{featuregate.PendingUserTTL: true}}
	if err := PendingUserTTLRequired(after)(); err != nil {
		t.Fatalf("required after activation = %v, want nil", err)
	}
}

// The check names the feature it was asked about, and another feature's
// activation does not satisfy it.
func TestClusterFeatureRequired_JudgesItsOwnFeature(t *testing.T) {
	const f = featuregate.EnrollmentEndorsement
	if required := clusterFeatureRequired(newStandaloneHost(), f); required != nil {
		t.Fatalf("clusterFeatureRequired(standalone) = %v, want nil (active)", required())
	}
	for name, host := range map[string]service.Host{
		"ungated cluster": &membershipHost{},
		"before":          gatedHost{enabled: map[feature.Feature]bool{featuregate.PendingUserTTL: true}},
	} {
		var notActive *feature.NotActiveError
		if err := clusterFeatureRequired(host, f)(); !errors.As(err, &notActive) || notActive.Feature != f || notActive.ShardID != 0 {
			t.Fatalf("%s: required = %v, want a cluster-wide NotActiveError(%s)", name, err, f)
		}
	}
	if err := clusterFeatureRequired(gatedHost{enabled: map[feature.Feature]bool{f: true}}, f)(); err != nil {
		t.Fatalf("required after activation = %v, want nil", err)
	}
}
