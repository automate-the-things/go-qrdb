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

package placementsend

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
func TestFeature_IsTheServersName(t *testing.T) {
	if Feature != string(featuregate.ServingSetPlacement) {
		t.Fatalf("Feature = %q; the server's is %q", Feature, featuregate.ServingSetPlacement)
	}
}

func TestRequire(t *testing.T) {
	policy := []byte(`{"epoch":1}`)
	cause := &transport.RequestError{Method: "Capabilities", StatusCode: denied, Err: errors.New("admin:capabilities")}
	down := &transport.RequestError{Method: "Capabilities", StatusCode: 503, Err: errors.New("unavailable")}
	for _, tc := range []struct {
		name        string
		policy      []byte
		report      *transport.CapabilitiesResponse
		err         error
		reads       int
		send        bool
		unsupported bool
	}{
		{name: "no policy reads nothing", err: down, send: true},
		{name: "empty policy reads nothing", policy: []byte{}, err: down, send: true},
		{name: "listed", policy: policy, report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", Feature}}, reads: 1, send: true},
		{name: "older server, no list", policy: policy, report: &transport.CapabilitiesResponse{Mode: "raft"}, reads: 1, unsupported: true},
		{name: "not activated", policy: policy, report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes"}}, reads: 1, unsupported: true},
		{name: "no report", policy: policy, reads: 1, unsupported: true},
		{name: "report denied", policy: policy, err: cause, reads: 1, unsupported: true},
		{name: "report failed", policy: policy, err: down, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			err := Require(context.Background(), &transport.CreateTenantRequest{ID: "acme", PlacementPolicy: tc.policy},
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

func TestRequire_NilRequest(t *testing.T) {
	if err := Require(context.Background(), nil, nil, denied); err != nil {
		t.Fatalf("Require(nil) = %v; want nil", err)
	}
}
