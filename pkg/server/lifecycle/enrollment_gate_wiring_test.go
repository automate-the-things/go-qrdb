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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// olderMemberHost is a host in whose cluster a member does not support
// enrollment.endorsement_enabled: every other feature is active.
type olderMemberHost struct{ *backend.LocalBackend }

func (olderMemberHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.EnrollmentEndorsement
}

// The node's enrollment settings wait for its host's feature gate: with an
// older member in the cluster, enrollment.endorsement_enabled is refused,
// while ek_required is stored and both settings are read.
func TestBuildServices_EndorsementWaitsForTheGate(t *testing.T) {
	host := olderMemberHost{newLocalHost()}
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	ctx := context.Background()
	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{
		Host: host, WatchHub: hub, DataDir: t.TempDir(), AuditLogger: audit.NewRingBuffer(64),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(ctx) })
	if _, err := node.Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	required, enabled := false, true
	want, err := node.TenantEnrollment.Set(ctx, "acme", enrollpolicy.Change{EKRequired: &required})
	if err != nil {
		t.Fatalf("a change of ek_required alone: %v", err)
	}
	var notActive *feature.NotActiveError
	if _, err := node.TenantEnrollment.Set(ctx, "acme", enrollpolicy.Change{EndorsementEnabled: &enabled}); !errors.As(err, &notActive) || notActive.Feature != featuregate.EnrollmentEndorsement {
		t.Fatalf("Set beside an older member = %v, want NotActiveError(%s)", err, featuregate.EnrollmentEndorsement)
	}
	if got, err := node.TenantEnrollment.Get(ctx, "acme"); err != nil || got != want || !got.Set || got.EndorsementEnabledSet {
		t.Fatalf("read back %+v, %v, want %+v", got, err, want)
	}
}
