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

package enrollmentsend

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const denied = 403

// Feature is the server's own name for it.
func TestEnrollmentFeature_IsTheServersName(t *testing.T) {
	if Feature != string(featuregate.EnrollmentEndorsement) {
		t.Fatalf("Feature = %q; the server's is %q", Feature, featuregate.EnrollmentEndorsement)
	}
}

func TestRequire_EnrollmentSettings(t *testing.T) {
	yes, no := true, false
	both := &transport.SetTenantEnrollmentRequest{TenantID: "acme", EKRequired: &no, EndorsementEnabled: &yes}
	cause := &transport.RequestError{Method: "Capabilities", StatusCode: denied, Err: errors.New("admin:capabilities")}
	down := &transport.RequestError{Method: "Capabilities", StatusCode: 503, Err: errors.New("unavailable")}
	for _, tc := range []struct {
		name        string
		req         *transport.SetTenantEnrollmentRequest
		report      *transport.CapabilitiesResponse
		err         error
		reads       int
		send        bool
		unsupported bool
	}{
		{name: "nil request reads nothing", err: down, send: true},
		{name: "no setting reads nothing", req: &transport.SetTenantEnrollmentRequest{TenantID: "acme"}, err: down, send: true},
		{name: "ek_required alone reads nothing", req: &transport.SetTenantEnrollmentRequest{EKRequired: &yes}, err: down, send: true},
		{name: "endorsement_enabled alone reads nothing", req: &transport.SetTenantEnrollmentRequest{EndorsementEnabled: &yes}, err: down, send: true},
		{name: "both false", req: &transport.SetTenantEnrollmentRequest{EKRequired: &no, EndorsementEnabled: &no}, report: &transport.CapabilitiesResponse{}, reads: 1, unsupported: true},
		{name: "listed", req: both, report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", Feature}}, reads: 1, send: true},
		{name: "older server, no list", req: both, report: &transport.CapabilitiesResponse{Mode: "raft"}, reads: 1, unsupported: true},
		{name: "not activated", req: both, report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes"}}, reads: 1, unsupported: true},
		{name: "no report", req: both, reads: 1, unsupported: true},
		{name: "report denied", req: both, err: cause, reads: 1, unsupported: true},
		{name: "report failed", req: both, err: down, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			err := Require(t.Context(), tc.req, func(context.Context) (*transport.CapabilitiesResponse, error) {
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
