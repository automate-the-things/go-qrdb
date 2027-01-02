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

// Package enrollmentsend is the client-side check every remote Go SDK
// transport runs before a SetTenantEnrollment that names both enrollment
// settings (docs/rolling-upgrades/engineering.md, clause (5)).
//
// A server that predates endorsement_enabled ignores the field: it stores
// ek_required and reports success. The capability report lists every gated
// feature the server's cluster has activated (ActiveFeatures), so the SDK
// sends both settings only to a server that lists enrollment-endorsement and
// refuses before sending to one that does not.
//
// A request that names one setting needs no such check: a server that does not
// know endorsement_enabled refuses a request that names nothing else.
package enrollmentsend

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Feature is the name of the gated cluster feature a request with
// endorsement_enabled needs: featuregate.EnrollmentEndorsement on the server.
const Feature = "enrollment-endorsement"

// Require decides, before a SetTenantEnrollment leaves the client, whether it
// may be sent. A request that does not name both settings passes and reads
// nothing. For one that does, Require reads the server's capability report
// through caps:
//
//   - the report lists Feature: the request is sent;
//   - the report does not list it (an older server, or a cluster that has not
//     activated it): *transport.CapabilityUnsupportedError and nothing is sent;
//   - the read is refused for the caller's permissions (a *transport.RequestError
//     whose StatusCode is deniedStatus, the transport's permission-denied
//     code): *transport.CapabilityUnsupportedError wrapping it, and nothing is
//     sent, since nothing confirms that the server stores both settings;
//   - any other failure of the read: the request is not sent and the error is
//     returned wrapped with what failed.
func Require(ctx context.Context, req *transport.SetTenantEnrollmentRequest, caps func(context.Context) (*transport.CapabilitiesResponse, error), deniedStatus int) error {
	if req == nil || req.EKRequired == nil || req.EndorsementEnabled == nil {
		return nil
	}
	report, err := caps(ctx)
	if err != nil {
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) && reqErr.StatusCode == deniedStatus {
			// Both stay in the chain: errors.As finds the capability
			// refusal and the server's *transport.RequestError.
			return fmt.Errorf("%w: %w", &transport.CapabilityUnsupportedError{
				Message: "enrollment settings not sent: the server refused the capability report that confirms " +
					"cluster feature " + Feature + "; a server without it stores ek_required alone: " +
					"grant the caller admin:capabilities, or set one setting per request",
			}, err)
		}
		return fmt.Errorf("SetTenantEnrollment with both settings: reading the server's capability report: %w", err)
	}
	if report == nil || !slices.Contains(report.ActiveFeatures, Feature) {
		return &transport.CapabilityUnsupportedError{
			Message: "enrollment settings not sent: cluster feature " + Feature +
				" is not active on the server (its capability report does not list it); a server without it " +
				"stores ek_required alone: wait for the activation or upgrade the server, or set ek_required in its own request",
		}
	}
	return nil
}
