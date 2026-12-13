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
