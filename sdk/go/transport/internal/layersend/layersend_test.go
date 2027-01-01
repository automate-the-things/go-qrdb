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

package layersend

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const denied = 403

// RequirePlan answers a create that names a plan as Require answers values of
// layers, and reads nothing for one that names none.
func TestRequirePlan(t *testing.T) {
	down := &transport.RequestError{Method: "Capabilities", StatusCode: 503, Err: errors.New("unavailable")}
	for _, tc := range []struct {
		name        string
		plan        string
		active      []string
		err         error
		send        bool
		unsupported bool
	}{
		{name: "no plan reads nothing", err: down, send: true},
		{name: "listed", plan: "pro", active: []string{Feature}, send: true},
		{name: "not listed", plan: "pro", active: []string{"guarded-writes"}, unsupported: true},
		{name: "report failed", plan: "pro", err: down},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := RequirePlan(context.Background(), "CreateTenant", tc.plan,
				func(context.Context) (*transport.CapabilitiesResponse, error) {
					return &transport.CapabilitiesResponse{ActiveFeatures: tc.active}, tc.err
				}, denied)
			if tc.send != (err == nil) {
				t.Fatalf("RequirePlan = %v; want send %t", err, tc.send)
			}
			var unsupported *transport.CapabilityUnsupportedError
			if errors.As(err, &unsupported) != tc.unsupported {
				t.Fatalf("RequirePlan = %v; want CapabilityUnsupportedError %t", err, tc.unsupported)
			}
			if tc.unsupported && !strings.Contains(err.Error(), "CreateTenant: plan not sent") {
				t.Fatalf("refusal %q does not say that the plan was not sent", err)
			}
		})
	}
}

// Feature is the server's own name for it.
func TestFeature_IsTheServersName(t *testing.T) {
	if Feature != string(featuregate.TenantPlanRecord) {
		t.Fatalf("Feature = %q; the server's is %q", Feature, featuregate.TenantPlanRecord)
	}
}

func TestRequire(t *testing.T) {
	cause := &transport.RequestError{Method: "Capabilities", StatusCode: denied, Err: errors.New("admin:capabilities")}
	down := &transport.RequestError{Method: "Capabilities", StatusCode: 503, Err: errors.New("unavailable")}
	for _, tc := range []struct {
		name        string
		count       int
		report      *transport.CapabilitiesResponse
		err         error
		reads       int
		send        bool
		unsupported bool
	}{
		{name: "no layers reads nothing", err: down, send: true},
		{name: "listed", count: 2, report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", Feature}}, reads: 1, send: true},
		{name: "older server, no list", count: 2, report: &transport.CapabilitiesResponse{Mode: "raft"}, reads: 1, unsupported: true},
		{name: "not activated", count: 2, report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes"}}, reads: 1, unsupported: true},
		{name: "no report", count: 2, reads: 1, unsupported: true},
		{name: "report denied", count: 2, err: cause, reads: 1, unsupported: true},
		{name: "report failed", count: 2, err: down, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			err := Require(context.Background(), "UpdateTenantQuotas", tc.count,
				func(context.Context) (*transport.CapabilitiesResponse, error) {
					reads++
					return tc.report, tc.err
				}, denied)
			if reads != tc.reads {
				t.Fatalf("the report was read %d time(s); want %d", reads, tc.reads)
			}
			if tc.send != (err == nil) {
				t.Fatalf("Require = %v; want send %t", err, tc.send)
			}
			if tc.send {
				return
			}
			var unsupported *transport.CapabilityUnsupportedError
			if errors.As(err, &unsupported) != tc.unsupported {
				t.Fatalf("Require = %v; want CapabilityUnsupportedError %t", err, tc.unsupported)
			}
			if tc.unsupported && !strings.Contains(err.Error(), Feature) {
				t.Fatalf("refusal %q does not name %s", err, Feature)
			}
			if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("Require = %v; want the read's error in its chain", err)
			}
		})
	}
}
