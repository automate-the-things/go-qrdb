// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package pendingttl is the send-side check the Go SDK's network transports
// run before a CreateUser that carries a pending-user TTL
// (docs/rolling-upgrades/engineering.md, clause (5); Q5 (b), ruling 1888).
//
// A server that predates the pending-user TTL drops the field and creates a
// pending account that never expires. The capability report lists every gated
// feature the server's cluster has activated (ActiveFeatures), so the SDK
// sends a TTL only to a server that lists pending-user-ttl and refuses before
// sending to one that does not.
package pendingttl

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Feature is the name of the gated cluster feature a TTL-bearing create
// needs: featuregate.PendingUserTTL on the server.
const Feature = "pending-user-ttl"

// Require decides, before a CreateUser leaves the client, whether its
// pending-user TTL may be sent.
//
// A request without a TTL (empty or zero) passes and reads nothing. A
// negative or malformed TTL is refused with *transport.RequestError. For a
// positive TTL, Require reads the server's capability report through caps:
//
//   - the report lists Feature: the create is sent;
//   - the report does not list it (an older server, which has no such list,
//     or a cluster that has not activated it): *transport.CapabilityUnsupportedError
//     and nothing is sent;
//   - the read is refused for the caller's permissions (a *transport.RequestError
//     whose StatusCode is deniedStatus, the transport's permission-denied
//     code): *transport.CapabilityUnsupportedError wrapping that
//     *transport.RequestError, and nothing is sent. The create needs positive
//     confirmation: a current server grants the report to every holder of
//     users:create (pkg/internal/impliedgrant on the server), so a denial comes from
//     a server that predates that grant, and may predate the TTL too, or from
//     a policy that denies the report; sending would leave an account that
//     never expires, which a caller without users:delete could not undo;
//   - any other failure of the read: the create is not sent and the error is
//     returned wrapped with what failed.
func Require(ctx context.Context, req *transport.CreateUserRequest, caps func(context.Context) (*transport.CapabilitiesResponse, error), deniedStatus int) error {
	d, err := req.PendingTTLDuration()
	if err != nil {
		return &transport.RequestError{Method: "CreateUser", Err: err}
	}
	if d == 0 {
		return nil
	}
	report, err := caps(ctx)
	if err != nil {
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) && reqErr.StatusCode == deniedStatus {
			// Both stay in the chain: errors.As finds the capability
			// refusal and the server's *transport.RequestError, with its
			// status, reason and metadata.
			return fmt.Errorf("%w: %w", &transport.CapabilityUnsupportedError{
				Message: "pending_ttl " + strconv.Quote(req.PendingTTL) + " not sent: the server refused the capability " +
					"report that confirms cluster feature " + Feature + " (a server that predates it grants the report " +
					"only to admin:capabilities, and may drop the TTL, leaving a pending user that never expires): " +
					"upgrade the server, or grant the caller admin:capabilities",
			}, err)
		}
		return fmt.Errorf("CreateUser with pending_ttl %s: reading the server's capability report: %w",
			strconv.Quote(req.PendingTTL), err)
	}
	if report == nil || !slices.Contains(report.ActiveFeatures, Feature) {
		return &transport.CapabilityUnsupportedError{
			Message: "pending_ttl " + strconv.Quote(req.PendingTTL) + " not sent: cluster feature " + Feature +
				" is not active yet on the server (its capability report does not list it); a server without it " +
				"drops the TTL and the pending user never expires: wait for the activation or upgrade the server",
		}
	}
	return nil
}

// Wire is the pending_ttl value a transport puts on the wire for req: the
// caller's string for a positive TTL, and "" for none, so an encoder that
// omits an empty field sends nothing. A TTL that parses to zero ("0s",
// "0h") means no expiry, exactly as an omitted one does, and Require passes
// it without reading the capability report; sending its string would hand an
// older server the very field clause (5) of docs/SPEC.md keeps from it, so it
// is omitted too. A negative or malformed TTL is the caller's to refuse
// first (Require, PendingTTLDuration); Wire returns "" for it as well.
func Wire(req *transport.CreateUserRequest) string {
	d, err := req.PendingTTLDuration()
	if err != nil || d == 0 {
		return ""
	}
	return req.PendingTTL
}
