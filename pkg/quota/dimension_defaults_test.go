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

package quota_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// A dimension's default is the one tenant.default_quotas has. A 0 there is no
// limit, and is -1 here, but for system_barrier_quota, where 0 is none.
func TestRegistry_DefaultsAreThoseOfTheConfiguration(t *testing.T) {
	r := quota.NewRegistry(false)
	limits := reflect.ValueOf(*config.DefaultConfig().Tenant.DefaultQuotas.ToQuotas())
	checked := 0
	for _, field := range reflect.VisibleFields(limits.Type()) {
		tag, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		want := limits.FieldByIndex(field.Index).Int()
		name, ok := strings.CutPrefix(tag, "max_")
		switch {
		case tag == "system_barrier_quota":
			name = "system_barrier_bytes"
		case !ok:
			continue
		case want == 0:
			want = -1
		}
		checked++
		if d, _ := r.Lookup(name); d.Default != want {
			t.Errorf("default of %q = %d, want %d", name, d.Default, want)
		}
	}
	if checked != 17 {
		t.Errorf("checked %d defaults, want 17", checked)
	}
}
