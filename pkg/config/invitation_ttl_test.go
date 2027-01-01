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
	"errors"
	"testing"
	"time"
)

func TestParseInvitationTTL_DefaultsAndParses(t *testing.T) {
	d, err := ParseInvitationTTL("")
	if err != nil || d != 24*time.Hour {
		t.Fatalf("empty: %v, %v; want 24h", d, err)
	}
	d, err = ParseInvitationTTL(" 15m ")
	if err != nil || d != 15*time.Minute {
		t.Fatalf("15m: %v, %v", d, err)
	}
	if d, err = ParseInvitationTTL("168h"); err != nil || d != MaxInvitationTTL {
		t.Fatalf("168h (the maximum): %v, %v", d, err)
	}
}

func TestParseInvitationTTL_RefusesNonPositiveTooLongAndGarbage(t *testing.T) {
	for _, in := range []string{"0", "-1h", "169h", "a day"} {
		if _, err := ParseInvitationTTL(in); err == nil {
			t.Errorf("ParseInvitationTTL(%q) accepted", in)
		}
	}
	var ve *ValidationError
	if _, err := ParseInvitationTTL("720h"); !errors.As(err, &ve) || ve.Field != "auth.invitation_ttl" {
		t.Fatalf("720h: err = %v, want *ValidationError on auth.invitation_ttl", err)
	}
}

func TestValidate_RefusesABadInvitationTTL(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Auth.InvitationTTL = "30d"
	var ve *ValidationError
	if err := cfg.Validate(); !errors.As(err, &ve) || ve.Field != "auth.invitation_ttl" {
		t.Fatalf("Validate() = %v, want a ValidationError on auth.invitation_ttl", err)
	}
	cfg.Auth.InvitationTTL = "2h"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() with 2h = %v", err)
	}
}
