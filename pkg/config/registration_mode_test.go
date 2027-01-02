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
)

func TestParseRegistrationMode_DefaultsAndParses(t *testing.T) {
	for in, want := range map[string]string{
		"":              RegistrationModeInviteOnly,
		"  ":            RegistrationModeInviteOnly,
		"invite_only":   RegistrationModeInviteOnly,
		"open":          RegistrationModeOpen,
		" open ":        RegistrationModeOpen,
		" invite_only ": RegistrationModeInviteOnly,
	} {
		got, err := ParseRegistrationMode(in)
		if err != nil || got != want {
			t.Errorf("ParseRegistrationMode(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

func TestParseRegistrationMode_RefusesOtherValues(t *testing.T) {
	for _, in := range []string{"inherit", "OPEN", "closed", "public"} {
		var ve *ValidationError
		if _, err := ParseRegistrationMode(in); !errors.As(err, &ve) || ve.Field != "auth.registration_mode" {
			t.Errorf("ParseRegistrationMode(%q): err = %v, want *ValidationError on auth.registration_mode", in, err)
		}
	}
}

func TestValidate_RefusesBadRegistrationMode(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Auth.RegistrationMode = "everyone"
	var ve *ValidationError
	if err := cfg.Validate(); !errors.As(err, &ve) || ve.Field != "auth.registration_mode" {
		t.Fatalf("Validate: err = %v, want *ValidationError on auth.registration_mode", err)
	}
}
