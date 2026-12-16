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

package pendingttl

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const denied = 403

// reads counts the capability reads Require makes and answers each with
// report and err.
type reads struct {
	n      int
	report *transport.CapabilitiesResponse
	err    error
}

func (r *reads) caps(context.Context) (*transport.CapabilitiesResponse, error) {
	r.n++
	return r.report, r.err
}

func ttlRequest(ttl string) *transport.CreateUserRequest {
	return &transport.CreateUserRequest{Username: "u", Pending: true, PendingTTL: ttl}
}

// A create without a TTL never reads the report: it carries no field an
// older server would drop.
func TestRequire_NoTTLReadsNothing(t *testing.T) {
	for _, ttl := range []string{"", "0s"} {
		r := &reads{err: errors.New("must not be read")}
		if err := Require(context.Background(), ttlRequest(ttl), r.caps, denied); err != nil || r.n != 0 {
			t.Fatalf("Require(pending_ttl=%q) = %v after %d read(s); want nil after 0", ttl, err, r.n)
		}
	}
}

// A negative or malformed TTL is refused as a request error before the
// report is read.
func TestRequire_InvalidTTLRefused(t *testing.T) {
	for _, ttl := range []string{"-1h", "soon"} {
		r := &reads{report: &transport.CapabilitiesResponse{ActiveFeatures: []string{Feature}}}
		err := Require(context.Background(), ttlRequest(ttl), r.caps, denied)
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || r.n != 0 {
			t.Fatalf("Require(pending_ttl=%q) = %v after %d read(s); want a RequestError after 0", ttl, err, r.n)
		}
	}
}

// A server that lists pending-user-ttl is sent the TTL.
func TestRequire_ListedFeatureSends(t *testing.T) {
	r := &reads{report: &transport.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", Feature}}}
	if err := Require(context.Background(), ttlRequest("1h"), r.caps, denied); err != nil || r.n != 1 {
		t.Fatalf("Require against a server listing %s = %v after %d read(s); want nil after 1", Feature, err, r.n)
	}
}

// A server that does not list it is refused before sending: an older server
// has no active-feature list at all, a current one has not activated the
// feature yet.
func TestRequire_UnlistedFeatureRefusedBeforeSend(t *testing.T) {
	for name, report := range map[string]*transport.CapabilitiesResponse{
		"older server, no list": {Mode: "raft"},
		"not activated":         {ActiveFeatures: []string{"guarded-writes"}},
		"no report":             nil,
	} {
		t.Run(name, func(t *testing.T) {
			r := &reads{report: report}
			err := Require(context.Background(), ttlRequest("24h"), r.caps, denied)
			var unsupported *transport.CapabilityUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("Require = %v; want *transport.CapabilityUnsupportedError", err)
			}
			for _, want := range []string{Feature, `"24h"`, "is not active yet"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("refusal %q does not name %s", err, want)
				}
			}
		})
	}
}

// A caller refused the capability read on its permissions has no positive
// confirmation that the server keeps the TTL, so the create is refused before
// it is sent: a current server grants the report to users:create, and one
// that refuses it may drop the TTL.
func TestRequire_DeniedReadRefused(t *testing.T) {
	cause := &transport.RequestError{Method: "Capabilities", StatusCode: denied, Err: errors.New("admin:capabilities")}
	r := &reads{err: cause}
	err := Require(context.Background(), ttlRequest("1h"), r.caps, denied)
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Require after a permission-denied read = %v; want *transport.CapabilityUnsupportedError", err)
	}
	for _, want := range []string{Feature, `"1h"`, "not sent", "admin:capabilities"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("refusal %q does not name %s", err, want)
		}
	}
	// The server's refusal stays in the chain beside the capability refusal,
	// with its status for the caller to inspect.
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr != cause || reqErr.StatusCode != denied {
		t.Fatalf("Require after a permission-denied read = %v; want the server's *transport.RequestError in its chain", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("Require after a permission-denied read = %v; want errors.Is to find the read's error", err)
	}
}

// Any other failure of the read refuses the create and keeps its cause.
func TestRequire_FailedReadRefused(t *testing.T) {
	for name, cause := range map[string]error{
		"other status":   &transport.RequestError{Method: "Capabilities", StatusCode: 503, Err: errors.New("unavailable")},
		"no status":      &transport.RequestError{Method: "Capabilities", Err: errors.New("dial")},
		"unimplemented":  &transport.CapabilityUnsupportedError{Message: "Capabilities"},
		"untyped":        context.DeadlineExceeded,
		"closed":         &transport.ClosedError{},
		"sealed barrier": &transport.BarrierSealedError{Message: "sealed"},
	} {
		t.Run(name, func(t *testing.T) {
			r := &reads{err: cause}
			err := Require(context.Background(), ttlRequest("1h"), r.caps, denied)
			if err == nil || !errors.Is(err, cause) {
				t.Fatalf("Require after a failed read (%v) = %v; want an error wrapping it", cause, err)
			}
			if !strings.Contains(err.Error(), "capability report") || !strings.Contains(err.Error(), `"1h"`) {
				t.Fatalf("error %q does not say what failed", err)
			}
		})
	}
}

// Wire keeps a positive TTL and turns every TTL with no expiry, including a
// parsed zero, into the empty string an omitempty encoder leaves off.
func TestWire_ZeroIsOmitted(t *testing.T) {
	for ttl, want := range map[string]string{
		"":     "",
		"0s":   "",
		"0h":   "",
		"0":    "",
		"1h":   "1h",
		"90s":  "90s",
		"-1h":  "",
		"soon": "",
	} {
		if got := Wire(ttlRequest(ttl)); got != want {
			t.Fatalf("Wire(pending_ttl=%q) = %q; want %q", ttl, got, want)
		}
	}
	if got := Wire(nil); got != "" {
		t.Fatalf("Wire(nil) = %q; want \"\"", got)
	}
}
