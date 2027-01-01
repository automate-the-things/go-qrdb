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

package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// limitTags returns the names a tenant record gives its limits.
func limitTags() []string {
	var tags []string
	for _, field := range reflect.VisibleFields(reflect.TypeFor[quota.Quotas]()) {
		if field.Type.Kind() == reflect.Pointer {
			tag, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			tags = append(tags, tag)
		}
	}
	return tags
}

// Every limit of a tenant record has a key of the same name in
// tenant.default_quotas, and the key's value reaches that limit.
func TestTenantQuotaDefaults_EveryQuotaHasAKey(t *testing.T) {
	tags := limitTags()
	if len(tags) != 17 {
		t.Fatalf("a tenant record has %d limits, want 17", len(tags))
	}
	path := filepath.Join(t.TempDir(), "qrdb.yaml")
	for _, tag := range tags {
		if err := os.WriteFile(path, []byte("tenant:\n  default_quotas:\n    "+tag+": 41\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(path)
		if err != nil {
			t.Errorf("tenant.default_quotas.%s: %v", tag, err)
			continue
		}
		got := reflect.ValueOf(*cfg.Tenant.DefaultQuotas.ToQuotas())
		want := reflect.ValueOf(*DefaultConfig().Tenant.DefaultQuotas.ToQuotas())
		for _, field := range reflect.VisibleFields(got.Type()) {
			if field.Type.Kind() != reflect.Pointer {
				continue
			}
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			limit := want.FieldByIndex(field.Index).Elem().Int()
			if name == tag {
				limit = 41
			}
			if v := got.FieldByIndex(field.Index).Elem().Int(); v != limit {
				t.Errorf("with %s set, %s = %d, want %d", tag, name, v, limit)
			}
		}
	}
}

// The defaults of a configuration that sets none.
func TestTenantQuotaDefaults_AllowWhatTheyAllowed(t *testing.T) {
	bounded := map[string]int64{
		"max_databases":          5,
		"max_replicas_per_group": 3,
		"max_total_replicas":     3,
		"max_storage_bytes":      1 << 30,
		"system_barrier_quota":   0,
	}
	got := reflect.ValueOf(*DefaultConfig().Tenant.DefaultQuotas.ToQuotas())
	for _, field := range reflect.VisibleFields(got.Type()) {
		if field.Type.Kind() != reflect.Pointer {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		want, ok := bounded[name]
		if !ok {
			want = -1
		}
		if v := got.FieldByIndex(field.Index).Elem().Int(); v != want {
			t.Errorf("default of %s = %d, want %d", name, v, want)
		}
	}
}
