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

import "testing"

func TestResolveTenantBarrierInitOptions_NoOptionsIsTheZeroSettings(t *testing.T) {
	got := ResolveTenantBarrierInitOptions()
	if got.KeyRef != "" || got.InitStatement != nil || got.PreparedRoster != nil || got.PreparedUnsealKeyCheck != nil {
		t.Fatalf("settings = %+v, want zero", got)
	}
	// An empty echo is the first request of a Shamir init and a nil option
	// is skipped: neither sets anything.
	got = ResolveTenantBarrierInitOptions(nil, WithPreparedShamir(nil, nil))
	if got.PreparedRoster != nil || got.PreparedUnsealKeyCheck != nil {
		t.Fatalf("settings = %+v, want no prepared split", got)
	}
}

func TestResolveTenantBarrierInitOptions_ReportsEverySetting(t *testing.T) {
	got := ResolveTenantBarrierInitOptions(
		WithBarrierKeyRef("kms://key"),
		WithInitStatement([]byte("statement")),
		WithPreparedShamir([]byte("roster"), []byte("check")),
	)
	if got.KeyRef != "kms://key" || string(got.InitStatement) != "statement" ||
		string(got.PreparedRoster) != "roster" || string(got.PreparedUnsealKeyCheck) != "check" {
		t.Fatalf("settings = %+v, want every option's value", got)
	}
}

func TestResolveTenantBarrierInitOptions_LaterOptionWins(t *testing.T) {
	got := ResolveTenantBarrierInitOptions(
		WithPreparedShamir([]byte("first"), []byte("first")),
		WithPreparedShamir([]byte("second"), []byte("second")),
	)
	if string(got.PreparedRoster) != "second" || string(got.PreparedUnsealKeyCheck) != "second" {
		t.Fatalf("settings = %+v, want the later echo", got)
	}
}
