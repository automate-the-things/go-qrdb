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
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// TestPlanGrants_ResolvesOverTheDefaults: a plan of the catalogue grants what
// it names and, for what it leaves out, the deployment's default entitlements;
// any other id is unknown.
func TestPlanGrants_ResolvesOverTheDefaults(t *testing.T) {
	grants := planGrants(Infra{
		Plans:                     quota.Catalogue{{ID: "team", Name: "Team", Quotas: map[string]int64{"databases": 7}}},
		DefaultTenantEntitlements: &quota.Entitlements{AllowDedicatedRaft: true},
	})
	got, err := grants("team")
	if err != nil {
		t.Fatalf("team: %v", err)
	}
	if got.Plan != "team" || got.Quotas == nil || got.Quotas.MaxDatabases == nil || *got.Quotas.MaxDatabases != 7 {
		t.Errorf("team grants %+v (quotas %+v), want 7 databases", got, got.Quotas)
	}
	if got.Entitlements == nil || !got.Entitlements.AllowDedicatedRaft {
		t.Errorf("team entitlements = %+v, want the default's dedicated raft", got.Entitlements)
	}
	var unknown *quota.UnknownPlanError
	if _, err := grants("gold"); !errors.As(err, &unknown) || unknown.ID != "gold" {
		t.Errorf("gold = %v, want UnknownPlanError", err)
	}
}

// TestPlanRecordRequired_FollowsTheGate: a node that is its own cluster gates
// nothing; a clustered node refuses until the feature is active everywhere,
// and a clustered host that gates no features refuses always.
func TestPlanRecordRequired_FollowsTheGate(t *testing.T) {
	if required := planRecordRequired(nil); required != nil {
		t.Errorf("planRecordRequired(nil) = %v, want nil", required())
	}
	if required := planRecordRequired(newStandaloneHost()); required != nil {
		t.Errorf("planRecordRequired(standalone) = %v, want nil", required())
	}
	var notActive *feature.NotActiveError
	if err := planRecordRequired(&membershipHost{})(); !errors.As(err, &notActive) || notActive.Feature != featuregate.TenantPlanRecord {
		t.Errorf("required on an ungated cluster = %v, want NotActiveError(%s)", err, featuregate.TenantPlanRecord)
	}
	before := gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantUndo: true}}
	if err := planRecordRequired(before)(); !errors.As(err, &notActive) || notActive.Feature != featuregate.TenantPlanRecord || notActive.ShardID != 0 {
		t.Errorf("required before activation = %v, want cluster-wide NotActiveError(%s)", err, featuregate.TenantPlanRecord)
	}
	after := gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantPlanRecord: true}}
	if err := planRecordRequired(after)(); err != nil {
		t.Errorf("required after activation = %v, want nil", err)
	}
}
