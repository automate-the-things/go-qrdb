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

package conformance

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// quotaLimits returns the limits of q by field name; an absent one is nil.
func quotaLimits(q *transport.TenantQuotas) map[string]*int64 {
	limits := map[string]*int64{}
	if q == nil {
		q = &transport.TenantQuotas{}
	}
	v := reflect.ValueOf(q).Elem()
	for i := range v.NumField() {
		if p, ok := v.Field(i).Interface().(*int64); ok {
			limits[v.Type().Field(i).Name] = p
		}
	}
	return limits
}

// everyQuota sets every limit of a TenantQuotas to n.
func everyQuota(n int64) transport.TenantQuotas {
	var q transport.TenantQuotas
	v := reflect.ValueOf(&q).Elem()
	for i := range v.NumField() {
		if _, ok := v.Field(i).Interface().(*int64); ok {
			v.Field(i).Set(reflect.ValueOf(&n))
		}
	}
	return q
}

// TestTenantQuotasAbsentZeroUnlimitedConformance: on every transport an absent
// quota reads back absent and is held to the default, 0 reads back 0 and
// allows none, and -1 reads back -1 and allows any amount.
func TestTenantQuotasAbsentZeroUnlimitedConformance(t *testing.T) {
	const id = "acme"
	def, err := quota.ResolveQuotas(nil, nil).Limit(quota.ResourceDatabases)
	if err != nil {
		t.Fatalf("default of %s: %v", quota.ResourceDatabases, err)
	}

	steps := []struct {
		name   string
		quotas transport.TenantQuotas
		// allowed is the number of databases the tenant may hold, -1 for any.
		allowed int64
	}{
		{"zero", everyQuota(0), 0},
		{"unlimited", everyQuota(-1), -1},
		{"absent", transport.TenantQuotas{}, def},
		{"one set, the rest absent", transport.TenantQuotas{MaxKeys: new(int64(0))}, def},
	}

	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCell(t, tk, permission.TenantsRead, permission.TenantsReadCross, permission.TenantsSetQuotas)
			svc := c.node.Services().Tenant
			if _, err := svc.CreateTenant(boundedCtx(t), id, "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
				t.Fatalf("CreateTenant(%s): %v", id, err)
			}
			ctx := c.callerCtx(t, tk)

			for _, step := range steps {
				want := quotaLimits(&step.quotas)
				set, err := c.tenants.UpdateTenantQuotas(ctx, &transport.UpdateTenantQuotasRequest{TenantID: id, Quotas: step.quotas})
				if err != nil {
					t.Fatalf("%s: %s: UpdateTenantQuotas: %v", tk, step.name, err)
				}
				if got := quotaLimits(set.Tenant.Quotas); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: %s: UpdateTenantQuotas returned %v; want %v", tk, step.name, deref(got), deref(want))
				}
				read, err := c.tenants.GetTenant(ctx, id)
				if err != nil {
					t.Fatalf("%s: %s: GetTenant: %v", tk, step.name, err)
				}
				if got := quotaLimits(read.Tenant.Quotas); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: %s: GetTenant returned %v; want %v", tk, step.name, deref(got), deref(want))
				}

				// What the number allows: the most databases that fit, then one more.
				fits := step.allowed
				if fits < 0 {
					fits = 1000
				}
				if fits > 0 {
					if _, err := svc.IncrementQuotaUsage(boundedCtx(t), id, quota.ResourceDatabases, fits); err != nil {
						t.Fatalf("%s: %s: %d databases were refused: %v", tk, step.name, fits, err)
					}
				}
				if step.allowed >= 0 {
					_, err := svc.IncrementQuotaUsage(boundedCtx(t), id, quota.ResourceDatabases, 1)
					var exceeded *tenant.QuotaExceededError
					if !errors.As(err, &exceeded) || exceeded.Limit != step.allowed {
						t.Fatalf("%s: %s: database %d = %v; want a refusal at limit %d", tk, step.name, fits+1, err, step.allowed)
					}
				}
				if fits > 0 {
					if _, err := svc.DecrementQuotaUsage(boundedCtx(t), id, quota.ResourceDatabases, fits); err != nil {
						t.Fatalf("%s: %s: release: %v", tk, step.name, err)
					}
				}
			}
		})
	}
}

// deref prints limits as numbers; an absent one is "absent".
func deref(limits map[string]*int64) map[string]any {
	out := make(map[string]any, len(limits))
	for name, p := range limits {
		if out[name] = "absent"; p != nil {
			out[name] = *p
		}
	}
	return out
}
