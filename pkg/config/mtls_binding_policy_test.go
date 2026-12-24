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

// auth.mtls_binding_policy (go-qrdb#517). The config layer only carries the
// string; auth.ParseMTLSBindingPolicy resolves it at the boot. These pin that
// an omitted key stays empty (which resolves to "required", the default) and that an operator's value reaches the struct.

func TestLoad_MTLSBindingPolicyOmittedIsEmpty(t *testing.T) {
	path := writeTemp(t, validYAML+`
auth:
  enabled: true
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Auth.MTLSBindingPolicy != "" {
		t.Fatalf("Auth.MTLSBindingPolicy = %q, want empty (the required default)", cfg.Auth.MTLSBindingPolicy)
	}
}

func TestLoad_MTLSBindingPolicyFromYAML(t *testing.T) {
	for _, want := range []string{"enrolled", "required"} {
		t.Run(want, func(t *testing.T) {
			path := writeTemp(t, validYAML+`
auth:
  enabled: true
  mtls_binding_policy: "`+want+`"
`)
			cfg, err := Load(path)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.Auth.MTLSBindingPolicy != want {
				t.Fatalf("Auth.MTLSBindingPolicy = %q, want %q", cfg.Auth.MTLSBindingPolicy, want)
			}
		})
	}
}

// TestLoad_MTLSBindingPolicyUnknownRefusedAtLoad: an unrecognised posture is a
// configuration error, not something a boot later has to guess about.
func TestLoad_MTLSBindingPolicyUnknownRefusedAtLoad(t *testing.T) {
	for _, bad := range []string{"requierd", "strict", "on"} {
		t.Run(bad, func(t *testing.T) {
			path := writeTemp(t, validYAML+`
auth:
  enabled: true
  mtls_binding_policy: "`+bad+`"
`)
			_, err := Load(path)
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != "auth.mtls_binding_policy" {
				t.Fatalf("Load = %v, want a ValidationError on auth.mtls_binding_policy", err)
			}
		})
	}
}
