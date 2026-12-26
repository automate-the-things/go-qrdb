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

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// auditSystemShard is the system shard the resolver tests route to; no fake
// home group uses it.
const auditSystemShard = 7

// errMetadataUnread is the lookup failure of fakeIsolation's "broken" tenant.
var errMetadataUnread = errors.New("tenant metadata unread")

// fakeIsolation is a service.AuditIsolationLookup: each tenant's isolation,
// tenant.ErrTenantNotFound for any other id.
type fakeIsolation map[string]tenant.IsolationType

func (f fakeIsolation) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if id == "broken" {
		return nil, errMetadataUnread
	}
	isolation, ok := f[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id, IsolationType: isolation}, nil
}

func newTestAuditResolver(isolation fakeIsolation) *homeAuditResolver {
	host := &groupHost{}
	return &homeAuditResolver{host: host, shardID: auditSystemShard, isolation: isolation, groups: &logGroups{host: host}}
}

func TestHomeAuditResolver_RoutesIsolatedTenantsToTheirHome(t *testing.T) {
	r := newTestAuditResolver(fakeIsolation{
		"vault":  tenant.IsolationBarrier,
		"disk":   tenant.IsolationVolume,
		"quorum": tenant.IsolationRaft,
		"shared": tenant.IsolationPrefix,
	})
	r.groups.attach(&fakeGroupServices{shards: map[string]uint64{
		"vault/" + database.TenantHomeName:  40,
		"disk/" + database.TenantHomeName:   41,
		"quorum/" + database.TenantHomeName: 42,
	}})
	for id, want := range map[string]uint64{
		"vault":         40,
		"disk":          41,
		"quorum":        42,
		"shared":        auditSystemShard,
		"ghost":         auditSystemShard,
		tenantid.System: auditSystemShard,
		"":              auditSystemShard,
	} {
		t.Run("tenant "+id, func(t *testing.T) {
			host, shardID, err := r.ResolveAuditShard(context.Background(), id)
			if err != nil || shardID != want || host != r.host {
				t.Fatalf("ResolveAuditShard(%q) = %v, %d, %v; want shard %d", id, host, shardID, err, want)
			}
		})
	}
}

func TestHomeAuditResolver_FailsClosedWithoutAHome(t *testing.T) {
	refuses := func(t *testing.T, r *homeAuditResolver, id string, is func(error) bool) {
		t.Helper()
		host, shardID, err := r.ResolveAuditShard(context.Background(), id)
		if err == nil || host != nil || shardID != 0 {
			t.Fatalf("ResolveAuditShard(%q) = %v, %d, %v; want a refusal naming no shard", id, host, shardID, err)
		}
		if !is(err) {
			t.Fatalf("ResolveAuditShard(%q) = %v (%T), want the typed refusal", id, err, err)
		}
	}
	unavailable := func(err error) bool {
		var e *service.BarrierStoreUnavailableError
		return errors.As(err, &e)
	}
	for _, isolation := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(isolation), func(t *testing.T) {
			r := newTestAuditResolver(fakeIsolation{"early": isolation, "locked": isolation, "late": isolation, "homeless": isolation})
			// No home groups attached yet.
			refuses(t, r, "early", unavailable)

			r.groups.attach(&fakeGroupServices{
				shards:  map[string]uint64{"late/" + database.TenantHomeName: 41},
				sealed:  map[string]bool{"locked/" + database.TenantHomeName: true},
				unknown: map[string]bool{"homeless/" + database.TenantHomeName: true},
				joining: map[uint64]bool{41: true},
			})
			refuses(t, r, "locked", func(err error) bool { return errors.Is(err, tenant.ErrTenantSealed) })
			refuses(t, r, "late", func(err error) bool {
				var e *TenantHomeCatchingUpError
				return errors.As(err, &e) && e.TenantID == "late"
			})
			refuses(t, r, "homeless", unavailable)
		})
	}
	t.Run("unread metadata", func(t *testing.T) {
		refuses(t, newTestAuditResolver(nil), "broken", func(err error) bool { return errors.Is(err, errMetadataUnread) })
	})
	t.Run("standalone", func(t *testing.T) {
		// A standalone node has no home groups: a barrier tenant's trail is in
		// its standalone home, refused while no homes are attached or the
		// node holds no barrier for it, and a dedicated tenant is refused.
		r := newTestAuditResolver(fakeIsolation{"vault": tenant.IsolationBarrier, "disk": tenant.IsolationVolume})
		reg := &seal.BarrierRegistry{}
		r.groups.attachLocal(reg, nil, nil)
		refuses(t, r, "vault", unavailable)
		r.groups.attachLocal(reg, nil, &LocalTenantHomes{registry: reg})
		refuses(t, r, "vault", func(err error) bool { return errors.Is(err, seal.ErrTenantNotFound) })
		refuses(t, r, "disk", func(err error) bool {
			var e *service.DedicatedTenantAuditNotSupportedError
			return errors.As(err, &e)
		})
	})
}
