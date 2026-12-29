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

package auth_test

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func TestAuthFactor_IsExpired(t *testing.T) {
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	forever := &auth.AuthFactor{ID: "forever"}
	if forever.IsExpired(at.AddDate(1000, 0, 0)) {
		t.Error("a factor without an ExpiresAt expired")
	}
	if forever.Clone().ExpiresAt != nil {
		t.Error("the clone of a factor without an ExpiresAt has one")
	}

	expiring := at
	f := &auth.AuthFactor{ID: "f", ExpiresAt: &expiring}
	for _, tc := range []struct {
		name string
		now  time.Time
		want bool
	}{
		{"the instant before", at.Add(-time.Microsecond), false},
		{"ExpiresAt itself", at, true},
		{"later", at.Add(time.Hour), true},
	} {
		if got := f.IsExpired(tc.now); got != tc.want {
			t.Errorf("IsExpired at %s = %v, want %v", tc.name, got, tc.want)
		}
	}
	if !f.IsActive() {
		t.Error("an expired, unrevoked factor is not active: expiry is not a revocation")
	}

	clone := f.Clone()
	if clone.ExpiresAt == nil || !clone.ExpiresAt.Equal(at) {
		t.Fatalf("clone.ExpiresAt = %v, want %v", clone.ExpiresAt, at)
	}
	if clone.ExpiresAt == f.ExpiresAt {
		t.Error("the clone shares the ExpiresAt pointer")
	}
}
