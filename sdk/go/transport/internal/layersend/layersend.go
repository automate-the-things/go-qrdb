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

// Package layersend is the send-side check the Go SDK's network transports run
// before an update of a tenant's quotas or entitlements that carries the
// values of layers (docs/rolling-upgrades/engineering.md, "SDK request
// fields").
//
// A server that does not know the field drops it and answers with success.
// The capability report lists every gated feature the server's cluster has
// activated (ActiveFeatures), so the SDK sends the values of layers only to a
// server that lists tenant-plan-record, and refuses before sending to one
// that does not.
package layersend

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Feature is the name of the gated cluster feature a tenant record needs to
// hold the values of layers: featuregate.TenantPlanRecord on the server.
const Feature = "tenant-plan-record"

// Require decides, before an update that carries count values of layers
// leaves the client, whether it may be sent. An update without any passes and
// reads nothing. For one with values, Require reads the server's capability
// report through caps:
//
//   - the report lists Feature: the update is sent;
//   - the report does not list it: *transport.CapabilityUnsupportedError, and
//     nothing is sent;
//   - the read is refused for the caller's permissions (a *transport.RequestError
//     whose StatusCode is deniedStatus, the transport's permission-denied
//     code): *transport.CapabilityUnsupportedError wrapping it, and nothing is
//     sent, since nothing confirms that the server keeps the values;
//   - any other failure of the read: the update is not sent and the error is
//     returned wrapped with what failed.
func Require(ctx context.Context, method string, count int, caps func(context.Context) (*transport.CapabilitiesResponse, error), deniedStatus int) error {
	if count == 0 {
		return nil
	}
	report, err := caps(ctx)
	if err != nil {
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) && reqErr.StatusCode == deniedStatus {
			// Both stay in the chain: errors.As finds the capability
			// refusal and the server's *transport.RequestError.
			return fmt.Errorf("%w: %w", &transport.CapabilityUnsupportedError{
				Message: method + ": layer values not sent: the server refused the capability report that confirms " +
					"cluster feature " + Feature + ": grant the caller admin:capabilities",
			}, err)
		}
		return fmt.Errorf("%s with layer values: reading the server's capability report: %w", method, err)
	}
	if report == nil || !slices.Contains(report.ActiveFeatures, Feature) {
		return &transport.CapabilityUnsupportedError{
			Message: method + ": layer values not sent: cluster feature " + Feature +
				" is not active on the server (its capability report does not list it): " +
				"wait for the activation or upgrade the server",
		}
	}
	return nil
}
