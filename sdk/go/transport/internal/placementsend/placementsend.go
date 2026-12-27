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

// Package placementsend is the send-side check the Go SDK's network
// transports run before a CreateTenant that carries a signed placement policy
// (docs/rolling-upgrades/engineering.md, clause (5)).
//
// A server that predates placement policies drops the field and creates the
// tenant with the default placement while it reports success: the tenant is
// told its data is confined when it is not. The capability report lists every
// gated feature the server's cluster has activated (ActiveFeatures), so the
// SDK sends a policy only to a server that lists serving-set-placement and
// refuses before sending to one that does not.
//
// SetTenantPlacementPolicy needs no such check: an older server has no such
// call and refuses it.
package placementsend

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Feature is the name of the gated cluster feature a create with a placement
// policy needs: featuregate.ServingSetPlacement on the server.
const Feature = "serving-set-placement"

// Require decides, before a CreateTenant leaves the client, whether its
// placement policy may be sent. A request without one passes and reads
// nothing. For one with a policy, Require reads the server's capability
// report through caps:
//
//   - the report lists Feature: the create is sent;
//   - the report does not list it (an older server, which has no such list,
//     or a cluster that has not activated it): *transport.CapabilityUnsupportedError
//     and nothing is sent;
//   - the read is refused for the caller's permissions (a *transport.RequestError
//     whose StatusCode is deniedStatus, the transport's permission-denied
//     code): *transport.CapabilityUnsupportedError wrapping it, and nothing is
//     sent, since nothing confirms that the server keeps the policy;
//   - any other failure of the read: the create is not sent and the error is
//     returned wrapped with what failed.
func Require(ctx context.Context, req *transport.CreateTenantRequest, caps func(context.Context) (*transport.CapabilitiesResponse, error), deniedStatus int) error {
	if req == nil || len(req.PlacementPolicy) == 0 {
		return nil
	}
	report, err := caps(ctx)
	if err != nil {
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) && reqErr.StatusCode == deniedStatus {
			// Both stay in the chain: errors.As finds the capability
			// refusal and the server's *transport.RequestError.
			return fmt.Errorf("%w: %w", &transport.CapabilityUnsupportedError{
				Message: "placement policy not sent: the server refused the capability report that confirms " +
					"cluster feature " + Feature + "; a server without it creates the tenant unrestricted: " +
					"grant the caller admin:capabilities",
			}, err)
		}
		return fmt.Errorf("CreateTenant with a placement policy: reading the server's capability report: %w", err)
	}
	if report == nil || !slices.Contains(report.ActiveFeatures, Feature) {
		return &transport.CapabilityUnsupportedError{
			Message: "placement policy not sent: cluster feature " + Feature +
				" is not active on the server (its capability report does not list it); a server without it " +
				"drops the policy and creates the tenant unrestricted: wait for the activation or upgrade the server",
		}
	}
	return nil
}
