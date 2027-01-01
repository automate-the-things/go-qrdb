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

package main

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// --limit is sent as written, 0 and -1 included, beside the limits of the
// typed flags; no --limit sends no layer.
func TestTenantUpdateQuotasCmd_LayerLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want map[string]int64
	}{
		{"none", []string{"--max-keys", "9"}, nil},
		{"several", []string{"--max-keys", "9", "--limit", "media.max_streams=12", "--limit", "media.max_rooms=0", "--limit", "other.max_seats=-1"},
			map[string]int64{"media.max_streams": 12, "media.max_rooms": 0, "other.max_seats": -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &sqliteVFSCapturingTenantService{mockTenantService: &mockTenantService{}}
			if _, err := executeTenantCmd(t, svc, append([]string{"update-quotas", "acme"}, tc.args...)...); err != nil {
				t.Fatalf("tenant update-quotas: %v", err)
			}
			if svc.quotas == nil || svc.quotas.MaxKeys == nil || *svc.quotas.MaxKeys != 9 {
				t.Fatalf("service saw quotas %+v, want MaxKeys 9", svc.quotas)
			}
			if !maps.Equal(svc.quotas.Layers, tc.want) {
				t.Fatalf("service saw layers %v, want %v", svc.quotas.Layers, tc.want)
			}
		})
	}
}

func TestTenantUpdateQuotasCmd_MalformedLimitIsRefused(t *testing.T) {
	for _, entries := range [][]string{
		{"media.max_streams"}, {"=3"}, {"media.max_streams="}, {"media.max_streams=many"}, {"media.max_streams=1.5"},
		{"media.max_streams=1", "media.max_streams=2"},
	} {
		svc := &sqliteVFSCapturingTenantService{mockTenantService: &mockTenantService{}}
		args := []string{"update-quotas", "acme"}
		for _, e := range entries {
			args = append(args, "--limit", e)
		}
		_, err := executeTenantCmd(t, svc, args...)
		var fe *InvalidFlagValueError
		if !errors.As(err, &fe) || fe.Flag != "limit" {
			t.Errorf("--limit %q = %v; want *InvalidFlagValueError for limit", entries, err)
		}
		if svc.quotas != nil {
			t.Errorf("--limit %q reached the service", entries)
		}
	}
}

// layeredTenants answers GetTenant with a tenant that has a plan, a plan request
// and the values of two layers, one of them not enforced.
type layeredTenants struct{ *mockTenantService }

func (layeredTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{
		ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix, Status: tenant.StatusActive,
		Quotas: &quota.Quotas{Layers: map[string]int64{"other.max_seats": -1, "media.max_streams": 12}},
		Entitlements: &quota.Entitlements{Layers: map[string]quota.EntitlementValue{
			"media.recording": {Granted: true},
			"media.codecs":    {Names: []string{"av1", "opus"}},
		}},
		Plan:        "silver",
		PlanRequest: &tenant.PlanRequest{Plan: "gold", RequestedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
		NotEnforced: []string{"other.max_seats"},
	}, nil
}

func TestTenantGetCmd_ShowsPlanAndLayers(t *testing.T) {
	out, err := executeTenantCmd(t, layeredTenants{&mockTenantService{}}, "get", "acme")
	if err != nil {
		t.Fatalf("tenant get: %v", err)
	}
	want := "Plan:       silver\n" +
		"Requested:  gold at 2026-01-02T03:04:05Z\n" +
		"Limit:      media.max_streams=12\n" +
		"Limit:      other.max_seats=-1 (not enforced)\n" +
		"Entitled:   media.codecs=av1,opus\n" +
		"Entitled:   media.recording=true\n"
	if !strings.Contains(out, want) {
		t.Fatalf("tenant get printed:\n%s\nwant in it:\n%s", out, want)
	}
}
