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
	"time"
)

func TestTenantHomesConfig_Defaults(t *testing.T) {
	var c TenantHomesConfig
	n, err := c.MaxOpenHomes()
	if err != nil || n != 256 {
		t.Fatalf("MaxOpenHomes() = %d, %v; want 256, nil", n, err)
	}
	d, err := c.IdleCloseDuration()
	if err != nil || d != 5*time.Minute {
		t.Fatalf("IdleCloseDuration() = %v, %v; want 5m, nil", d, err)
	}
}

func TestTenantHomesConfig_Set(t *testing.T) {
	c := TenantHomesConfig{MaxOpen: 12, IdleClose: "90s"}
	if n, err := c.MaxOpenHomes(); err != nil || n != 12 {
		t.Fatalf("MaxOpenHomes() = %d, %v; want 12, nil", n, err)
	}
	if d, err := c.IdleCloseDuration(); err != nil || d != 90*time.Second {
		t.Fatalf("IdleCloseDuration() = %v, %v; want 90s, nil", d, err)
	}
}

func TestTenantHomesConfig_Refused(t *testing.T) {
	var ve *ValidationError
	if _, err := (TenantHomesConfig{MaxOpen: -1}).MaxOpenHomes(); !errors.As(err, &ve) || ve.Field != "storage.tenant_homes.max_open" {
		t.Fatalf("MaxOpen -1: err = %v, want ValidationError on storage.tenant_homes.max_open", err)
	}
	for _, s := range []string{"soon", "0s", "-1m"} {
		if _, err := (TenantHomesConfig{IdleClose: s}).IdleCloseDuration(); !errors.As(err, &ve) || ve.Field != "storage.tenant_homes.idle_close" {
			t.Fatalf("IdleClose %q: err = %v, want ValidationError on storage.tenant_homes.idle_close", s, err)
		}
	}
}
