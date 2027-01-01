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

// Package systemnodesend is the send-side check the Go SDK's network
// transports run before a MintJoinToken or an ApproveJoinRequest that says the
// node is the system tenant's (docs/rolling-upgrades/engineering.md, clause
// (5)).
//
// A server that predates the mark drops the field and reports success: the
// caller is told of a system node that no record names. The capability report
// lists every gated feature the server's cluster has activated
// (ActiveFeatures), so the SDK sends the mark only to a server that lists
// system-node-record and refuses before sending to one that does not.
//
// SetSystemNode needs no such check: an older server has no such call and
// refuses it.
package systemnodesend

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Feature is the name of the gated cluster feature the mark needs:
// featuregate.SystemNodeRecord on the server.
const Feature = "system-node-record"

// Require decides, before the call method leaves the client, whether its
// system-node mark may be sent. A call without the mark passes and reads
// nothing. For one with it, Require reads the server's capability report
// through caps:
//
//   - the report lists Feature: the call is sent;
//   - the report does not list it (an older server, which has no such list,
//     or a cluster that has not activated it): *transport.CapabilityUnsupportedError
//     and nothing is sent;
//   - the read is refused for the caller's permissions (a *transport.RequestError
//     whose StatusCode is deniedStatus, the transport's permission-denied
//     code): *transport.CapabilityUnsupportedError wrapping it, and nothing is
//     sent, since nothing confirms that the server records the mark;
//   - any other failure of the read: the call is not sent and the error is
//     returned wrapped with what failed.
func Require(ctx context.Context, method string, systemNode bool, caps func(context.Context) (*transport.CapabilitiesResponse, error), deniedStatus int) error {
	if !systemNode {
		return nil
	}
	report, err := caps(ctx)
	if err != nil {
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) && reqErr.StatusCode == deniedStatus {
			// Both stay in the chain: errors.As finds the capability
			// refusal and the server's *transport.RequestError.
			return fmt.Errorf("%w: %w", &transport.CapabilityUnsupportedError{
				Message: method + " with the system-node mark not sent: the server refused the capability report " +
					"that confirms cluster feature " + Feature + ": grant the caller admin:capabilities",
			}, err)
		}
		return fmt.Errorf("%s with the system-node mark: reading the server's capability report: %w", method, err)
	}
	if report == nil || !slices.Contains(report.ActiveFeatures, Feature) {
		return &transport.CapabilityUnsupportedError{
			Message: method + " with the system-node mark not sent: cluster feature " + Feature +
				" is not active on the server (its capability report does not list it): " +
				"wait for the activation or upgrade the server",
		}
	}
	return nil
}
