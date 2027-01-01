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
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestResolveStartFlags_TenantQuotasWithoutAConfig: a start without --config
// limits no quota but the system barrier's, and one with a config file takes
// tenant.default_quotas from it.
func TestResolveStartFlags_TenantQuotasWithoutAConfig(t *testing.T) {
	defaults := reflect.ValueOf(resolveWithArgs(t).tenantConfig.DefaultQuotas)
	for i := range defaults.NumField() {
		name, want := defaults.Type().Field(i).Name, int64(-1)
		if defaults.Field(i).Kind() == reflect.Map {
			assert.Empty(t, defaults.Field(i).Interface(), name)
			continue
		}
		if name == "SystemBarrierQuota" {
			want = 0
		}
		assert.Equal(t, want, defaults.Field(i).Int(), name)
	}

	cfgPath := writeBindHostConfig(t, `  host: "127.0.0.1"
  admin_port: 19443
tenant:
  default_quotas:
    max_databases: 0
`)
	fromFile := resolveWithArgs(t, "--config", cfgPath).tenantConfig.DefaultQuotas
	want := qrdbconfig.DefaultConfig().Tenant.DefaultQuotas
	want.MaxDatabases = 0
	assert.Equal(t, want, fromFile)
}
