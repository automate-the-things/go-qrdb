// Copyright (c) 2026 Jeremy Hahn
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

package middleware

import (
	"context"
	"net"
	"net/netip"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Transport names the listener a Call came in on. It is recorded in the
// audit record of the call's admission decision.
type Transport string

// The transports whose requests are admitted through Admit.
const (
	TransportGRPC     Transport = "grpc"
	TransportUnix     Transport = "unix"
	TransportREST     Transport = "rest"
	TransportQUIC     Transport = "quic"
	TransportMCP      Transport = "mcp"
	TransportEmbedded Transport = "embedded"
)

// Audit metadata keys under which auditDecision records the admitted call.
const (
	admitMethodAuditKey    = "method"
	admitTransportAuditKey = "transport"
)

// Call is one request as a transport hands it to Admit: what is being called,
// over which transport, under which permission, and from where.
type Call struct {
	// Method is the full gRPC method name, "/package.Service/Method": the
	// identity of the operation on every transport (plan 2357).
	Method string
	// Transport is the listener the request came in on.
	Transport Transport
	// Permission is the permission the method is served under. For a public
	// call it is the rate-limit policy the call draws on, and may be empty
	// when the method throttles itself.
	Permission permission.Permission
	// Public marks a method served with no login. It is throttled by Source
	// and not authorized.
	Public bool
	// Source is the caller's network address, "host" or "host:port". Only a
	// public call uses it: the port is dropped, so a caller cannot reset its
	// bucket by reconnecting.
	Source string
}

// NoPermissionError is Admit's refusal of a non-public method that declares
// no permission. A method nobody declared a permission for is denied, never
// served open, so an adapter that forgets to look the permission up fails
// closed. It is classified as unauthorized (it unwraps to
// auth.ErrUnauthorized).
type NoPermissionError struct {
	// Method is the full method name that carried no permission.
	Method string
}

func (e *NoPermissionError) Error() string {
	return "auth/middleware: method " + e.Method + " declares no permission"
}

// Unwrap returns auth.ErrUnauthorized, so every transport answers this
// refusal as it answers any other denial.
func (e *NoPermissionError) Unwrap() error { return auth.ErrUnauthorized }

// admitCallKey is the context key under which Admit hands its Call to
// auditDecision.
type admitCallKey struct{}

// admittedCall returns the Call Admit is deciding, when ctx is one Admit
// derived.
func admittedCall(ctx context.Context) (Call, bool) {
	call, ok := ctx.Value(admitCallKey{}).(Call)
	return call, ok
}

// Admit is the one admission decision for a request on any transport. The
// identity is the one the transport's authentication put in ctx. The order
// of refusals is held here, and only here:
//
//  1. a public call is throttled by its source address under its policy and
//     is otherwise admitted, with no authentication or authorization;
//  2. no identity: auth.ErrUnauthenticated, not audited (there is no one to
//     attribute it to, as on every transport before Admit);
//  3. a method with no permission: *NoPermissionError, audited;
//  4. authorize: a revoked delegation, then the rate limit (throttled), then
//     the tenant status and RBAC decision (denied), then the attested-caller
//     gate, each audited.
//
// Every audit record written for the call names its method and transport.
// A nil receiver means authentication is disabled, and admits.
func (m *AuthMiddleware) Admit(ctx context.Context, call Call) error {
	if m == nil {
		return nil
	}
	ctx = context.WithValue(ctx, admitCallKey{}, call)
	if call.Public {
		return m.admitPublic(ctx, call)
	}
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return auth.ErrUnauthenticated
	}
	if call.Permission == "" {
		err := &NoPermissionError{Method: call.Method}
		if auditErr := m.auditDecision(ctx, identity, call.Permission, err); auditErr != nil {
			return auditErr
		}
		return err
	}
	return m.authorize(ctx, identity, call.Permission)
}

// admitPublic throttles a no-login call by its source host: first under the
// rule that names its method, when one does, and then under the call's
// policy. An empty policy, like an unwired limiter, admits: such a method
// throttles itself. A refusal is audited, as CheckLoginRateLimit audits one.
func (m *AuthMiddleware) admitPublic(ctx context.Context, call Call) error {
	source := publicSourceKey(call.Source)
	if err := m.checkMethodRateLimit("", source, call.Method, call.Permission); err != nil {
		identity := &auth.Identity{Subject: source, TenantID: tenantid.Normalize("")}
		if auditErr := m.auditDecision(ctx, identity, call.Permission, err); auditErr != nil {
			return auditErr
		}
		return err
	}
	if call.Permission == "" {
		return nil
	}
	return m.CheckLoginRateLimit(ctx, "", source, call.Permission)
}

// publicSourceKey is the bucket subject of a public call from source: the
// host with any port dropped and, when the host is an IP address, the
// address in its canonical form with an IPv4-mapped IPv6 address unmapped
// and any IPv6 zone in its canonical form (canonicalZone). Every spelling of
// one host ("2001:db8::1", "2001:0db8:0:0:0:0:0:1",
// "[::ffff:192.0.2.1]:5000", "192.0.2.1") therefore draws on one bucket; so
// does one link-local peer whether an adapter names its link by interface
// ("[fe80::1%eth0]:5000") or by index ("fe80::1%2"), while fe80::1 on two
// links is two hosts and draws on two buckets.
// pkg/clientlimit drops the zone instead, merging those two hosts; that key
// predates this one and is issue #2669.
// A host that is not an IP address is used as given.
func publicSourceKey(source string) string {
	host := source
	if h, _, err := net.SplitHostPort(source); err == nil {
		host = h
	} else if len(host) > 1 && host[0] == '[' && host[len(host)-1] == ']' {
		host = host[1 : len(host)-1]
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap()
		if zone := addr.Zone(); zone != "" {
			addr = addr.WithZone(canonicalZone(zone))
		}
		return addr.String()
	}
	return host
}

// canonicalZone is the one spelling of an IPv6 zone: a numeric zone is the
// interface index in decimal; a named zone is the index of the interface of
// that name; a name that names no interface here is kept as written.
func canonicalZone(zone string) string {
	if index, err := strconv.ParseUint(zone, 10, 32); err == nil {
		return strconv.FormatUint(index, 10)
	}
	if ifi, err := net.InterfaceByName(zone); err == nil {
		return strconv.Itoa(ifi.Index)
	}
	return zone
}
