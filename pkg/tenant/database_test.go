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

package tenant

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// ComposeNamespace
// ---------------------------------------------------------------------------

func TestComposeNamespace(t *testing.T) {
	cases := []struct {
		tenant, db, want string
	}{
		{"system", "system", "system/system/"}, // bootstrap pair is prefixed
		{"system", "", "system/system/"},       // empty db falls back to DefaultDatabase
		{"", "", "system/system/"},             // empty tenant+db == bootstrap pair
		{"system", "reports", "system/reports/"},
		{"acme", "system", "acme/system/"},
		{"acme", "", "acme/system/"}, // empty db falls back to DefaultDatabase, not the tenant's own name
		{"acme", "reports", "acme/reports/"},
	}
	for _, c := range cases {
		got := ComposeNamespace(c.tenant, c.db)
		if got != c.want {
			t.Errorf("ComposeNamespace(%q,%q)=%q, want %q", c.tenant, c.db, got, c.want)
		}
	}
}

// TestComposeNamespace_FallbacksUseCanonicalConstants pins the L5 fix: the
// empty-input fallbacks are the package's own tenantid.System/DefaultDatabase
// constants, not caller-supplied values — this is what makes ComposeNamespace
// the single canonical formula instead of one of two independently-configured
// implementations that only happened to agree.
func TestComposeNamespace_FallbacksUseCanonicalConstants(t *testing.T) {
	want := tenantid.System + "/" + DefaultDatabase + "/"
	if got := ComposeNamespace("", ""); got != want {
		t.Fatalf("ComposeNamespace(\"\",\"\") = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// WithDatabase / DatabaseFromContext
// ---------------------------------------------------------------------------

func TestDatabaseFromContext_DefaultsWhenUnset(t *testing.T) {
	if got := DatabaseFromContext(context.Background()); got != DefaultDatabase {
		t.Errorf("DatabaseFromContext(unset) = %q, want %q", got, DefaultDatabase)
	}
}

func TestDatabaseFromContext_DefaultsWhenEmpty(t *testing.T) {
	ctx := WithDatabase(context.Background(), "")
	if got := DatabaseFromContext(ctx); got != DefaultDatabase {
		t.Errorf("DatabaseFromContext(empty) = %q, want %q", got, DefaultDatabase)
	}
}

func TestDatabaseFromContext_RoundTrips(t *testing.T) {
	ctx := WithDatabase(context.Background(), "reports")
	if got := DatabaseFromContext(ctx); got != "reports" {
		t.Errorf("DatabaseFromContext = %q, want %q", got, "reports")
	}
}
