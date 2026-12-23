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
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

const admitTestMethod = "/acme.widgets.v1.WidgetService/GetWidget"

// admitLimited is a middleware whose limiter allows one call per policy
// bucket of perm, with the given authorizer and audit logger.
func admitLimited(t *testing.T, authz auth.Authorizer, logger audit.Logger, perm permission.Permission) *AuthMiddleware {
	t.Helper()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	policies := ratelimit.NewRegistry()
	policies.Register(perm, ratelimit.Policy{RatePerSecond: 0.001, Burst: 1})
	opts := []Option{WithRateLimiter(limiter), WithRateLimitPolicies(policies)}
	if logger != nil {
		opts = append(opts, WithAuditLogger(logger))
	}
	return newTestMiddleware(authz, opts...)
}

func aliceContext() context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"})
}

func requireRateLimited(t *testing.T, err error) {
	t.Helper()
	var rl *RateLimitedError
	if !errors.As(err, &rl) {
		t.Fatalf("err = %T(%v), want *RateLimitedError", err, err)
	}
}

// TestAdmit_OrderOfRefusals pins the order Admit refuses in: unauthenticated,
// then throttled, then denied, then the attested-caller gate.
func TestAdmit_OrderOfRefusals(t *testing.T) {
	call := Call{Method: admitTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}

	t.Run("unauthenticated before throttled and denied", func(t *testing.T) {
		authz := &mockAuthorizer{err: auth.ErrUnauthorized}
		m := admitLimited(t, authz, nil, permission.KVGet)
		for i := 0; i < 3; i++ {
			if err := m.Admit(context.Background(), call); !errors.Is(err, auth.ErrUnauthenticated) {
				t.Fatalf("call %d: err = %v, want auth.ErrUnauthenticated", i, err)
			}
		}
		if got := authz.calls.Load(); got != 0 {
			t.Fatalf("authorizer called %d times for an unauthenticated call, want 0", got)
		}
	})

	t.Run("throttled before denied", func(t *testing.T) {
		authz := &mockAuthorizer{err: auth.ErrUnauthorized}
		m := admitLimited(t, authz, nil, permission.KVGet)
		ctx := aliceContext()
		if err := m.Admit(ctx, call); ClassifyAuthError(err) != AuthFailureUnauthorized {
			t.Fatalf("first call: err = %v, want the authorizer's denial", err)
		}
		requireRateLimited(t, m.Admit(ctx, call))
		if got := authz.calls.Load(); got != 1 {
			t.Fatalf("authorizer called %d times, want 1: the throttled call must not reach it", got)
		}
	})

	t.Run("denied before the attested-caller gate", func(t *testing.T) {
		f := newGateFixture(t)
		gated := Call{Method: admitTestMethod, Transport: TransportGRPC, Permission: gatedPerm}
		f.authz.err = auth.ErrUnauthorized
		if err := f.m.Admit(f.ctx, gated); !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("err = %v, want the authorizer's denial", err)
		}
		if f.verifier.callCount() != 0 {
			t.Fatal("the attested-caller gate ran on a denied call")
		}

		f.authz.err = nil
		requirePeerRefusal(t, f.m.Admit(f.ctx, gated), f.subject, PeerAttestationNoEvidence, false)

		f.attest()
		if err := f.m.Admit(f.ctx, gated); err != nil {
			t.Fatalf("attested, granted call refused: %v", err)
		}
	})
}

// TestAdmit_PublicThrottledBySource: a public call is throttled by the host
// it came from under its policy, and never reaches authentication or the
// authorizer.
func TestAdmit_PublicThrottledBySource(t *testing.T) {
	authz := &mockAuthorizer{err: auth.ErrUnauthorized}
	m := admitLimited(t, authz, nil, permission.AdminHealth)
	call := func(source string) Call {
		return Call{Method: admitTestMethod, Transport: TransportQUIC, Permission: permission.AdminHealth, Public: true, Source: source}
	}

	if err := m.Admit(context.Background(), call("192.0.2.1:5000")); err != nil {
		t.Fatalf("first public call refused: %v", err)
	}
	// A new port is the same caller: reconnecting does not reset the bucket.
	requireRateLimited(t, m.Admit(context.Background(), call("192.0.2.1:5001")))
	if err := m.Admit(context.Background(), call("192.0.2.2:5000")); err != nil {
		t.Fatalf("another source's public call refused: %v", err)
	}
	// A bare host is the same bucket as host:port.
	requireRateLimited(t, m.Admit(context.Background(), call("192.0.2.2")))
	// An IPv4-mapped IPv6 spelling is the same host as the IPv4 address.
	requireRateLimited(t, m.Admit(context.Background(), call("[::ffff:192.0.2.2]:6000")))
	requireRateLimited(t, m.Admit(context.Background(), call("::ffff:192.0.2.1")))

	// Every spelling of one IPv6 address is one bucket: compressed, expanded,
	// upper case, bracketed, with and without a port.
	if err := m.Admit(context.Background(), call("[2001:db8::1]:5000")); err != nil {
		t.Fatalf("first IPv6 public call refused: %v", err)
	}
	for _, spelling := range []string{
		"[2001:0db8:0000:0000:0000:0000:0000:0001]:5001",
		"2001:DB8:0:0:0:0:0:1",
		"[2001:db8:0::1]",
		"2001:db8::0001",
	} {
		requireRateLimited(t, m.Admit(context.Background(), call(spelling)))
	}

	// One link is one bucket however its zone is spelled; two links are two
	// hosts with two buckets.
	if err := m.Admit(context.Background(), call("[fe80::1%2]:5000")); err != nil {
		t.Fatalf("first zoned public call refused: %v", err)
	}
	requireRateLimited(t, m.Admit(context.Background(), call("fe80::1%02")))
	if err := m.Admit(context.Background(), call("fe80::1%3")); err != nil {
		t.Fatalf("a public call from the same address on another link refused: %v", err)
	}
	if err := m.Admit(context.Background(), call("fe80::1")); err != nil {
		t.Fatalf("a public call from the address with no zone refused: %v", err)
	}
	if lo, ok := loopbackInterface(t); ok {
		named := "[fe80::2%" + lo.Name + "]:5000"
		if err := m.Admit(context.Background(), call(named)); err != nil {
			t.Fatalf("first public call from %s refused: %v", named, err)
		}
		requireRateLimited(t, m.Admit(context.Background(), call("fe80::2%"+strconv.Itoa(lo.Index))))
	}

	// A public method with no policy throttles itself and is admitted.
	free := Call{Method: admitTestMethod, Transport: TransportQUIC, Public: true, Source: "192.0.2.1:1"}
	for i := 0; i < 3; i++ {
		if err := m.Admit(context.Background(), free); err != nil {
			t.Fatalf("call %d of a public method with no policy refused: %v", i, err)
		}
	}
	if got := authz.calls.Load(); got != 0 {
		t.Fatalf("authorizer called %d times for public calls, want 0", got)
	}
}

// countingLimiter is a ratelimit.Limiter that counts its Allow calls.
type countingLimiter struct {
	ratelimit.Limiter
	allows atomic.Int64
}

func (c *countingLimiter) Allow(key string, policy ratelimit.Policy) (bool, time.Duration) {
	c.allows.Add(1)
	return c.Limiter.Allow(key, policy)
}

// TestAdmit_PublicZoneLookupFails: a link-local peer whose bucket is spent
// stays throttled when the interface lookup then fails (the name is never a
// second, full bucket); a zone never learned is refused, classified
// unavailable and audited under its reported source, with no Allow call on
// the limiter; a failed audit sink surfaces as the refusal; and a call no
// rule throttles is never looked up.
func TestAdmit_PublicZoneLookupFails(t *testing.T) {
	logger := &mockAuditLogger{}
	limiter := &countingLimiter{Limiter: ratelimit.NewTokenBucketLimiter()}
	t.Cleanup(func() { _ = limiter.Close() })
	policies := ratelimit.NewRegistry()
	policies.Register(permission.AdminHealth, ratelimit.Policy{RatePerSecond: 0.001, Burst: 1})
	m := newTestMiddleware(&mockAuthorizer{err: auth.ErrUnauthorized},
		WithRateLimiter(limiter), WithRateLimitPolicies(policies), WithAuditLogger(logger))
	call := func(source string) Call {
		return Call{Method: admitTestMethod, Transport: TransportQUIC, Permission: permission.AdminHealth, Public: true, Source: source}
	}
	lookupErr := errors.New("netlink: no buffer space available")
	table := func() ([]net.Interface, error) {
		return []net.Interface{{Index: 7, Name: "eth7"}, {Index: 8, Name: "eth8"}}, nil
	}
	failing := func() ([]net.Interface, error) { return nil, lookupErr }

	m.zones.interfaces = table
	if err := m.Admit(context.Background(), call("[fe80::1%eth7]:5000")); err != nil {
		t.Fatalf("first zoned public call refused: %v", err)
	}
	requireRateLimited(t, m.Admit(context.Background(), call("fe80::1%7")))

	m.zones.interfaces = failing
	requireRateLimited(t, m.Admit(context.Background(), call("[fe80::1%eth7]:5001")))

	allows, audited := limiter.allows.Load(), len(logger.entries)
	source := "[fe80::1%eth8]:5000"
	err := m.Admit(context.Background(), call(source))
	var zoneErr *zoneLookupError
	if !errors.As(err, &zoneErr) || zoneErr.zone != "eth8" || !errors.Is(err, lookupErr) {
		t.Fatalf("a never-learned zone on a failed lookup: err = %T(%v), want *zoneLookupError for eth8", err, err)
	}
	if got := ClassifyAuthError(err); got != AuthFailureUnavailable || !got.Retryable() {
		t.Fatalf("a zone lookup refusal is classified %v, want a retryable AuthFailureUnavailable", got)
	}
	if got := limiter.allows.Load(); got != allows {
		t.Fatalf("the refused call made %d Allow calls, want 0", got-allows)
	}
	if len(logger.entries) != audited+1 {
		t.Fatalf("the refusal wrote %d audit records, want 1", len(logger.entries)-audited)
	}
	if e := logger.entries[audited]; e.Subject != source || e.Result != audit.ResultDenied ||
		e.Metadata[admitMethodAuditKey] != admitTestMethod || e.Metadata[admitTransportAuditKey] != string(TransportQUIC) {
		t.Fatalf("audit record of the refusal = %+v, want a denial of %s over %s from %s", e, admitTestMethod, TransportQUIC, source)
	}

	// A failed audit sink fails the refusal closed, still with no charge.
	logger.err = errors.New("disk full")
	var gate *audit.GateError
	if err := m.Admit(context.Background(), call(source)); !errors.As(err, &gate) {
		t.Fatalf("a zone lookup refusal with a failed audit sink: err = %T(%v), want *audit.GateError", err, err)
	}
	if got := limiter.allows.Load(); got != allows {
		t.Fatalf("the refused calls made %d Allow calls, want 0", got-allows)
	}
	logger.err = nil

	// Once the lookup works, the peer's first call is admitted.
	m.zones.interfaces = table
	if err := m.Admit(context.Background(), call("fe80::1%eth8")); err != nil {
		t.Fatalf("first call after the failed lookup refused: %v", err)
	}
	requireRateLimited(t, m.Admit(context.Background(), call("fe80::1%8")))

	// No rule throttles the call: its source is not looked up.
	looked := 0
	m.zones.interfaces = func() ([]net.Interface, error) {
		looked++
		return nil, lookupErr
	}
	free := Call{Method: admitTestMethod, Transport: TransportQUIC, Public: true, Source: "fe80::1%eth9"}
	if err := m.Admit(context.Background(), free); err != nil {
		t.Fatalf("a public call no rule throttles refused: %v", err)
	}
	unwired := newTestMiddleware(&mockAuthorizer{err: auth.ErrUnauthorized})
	unwired.zones.interfaces = m.zones.interfaces
	if err := unwired.Admit(context.Background(), call("fe80::1%eth9")); err != nil {
		t.Fatalf("a public call with no limiter wired refused: %v", err)
	}
	if looked != 0 {
		t.Fatalf("interface table read %d times for calls no rule throttles, want 0", looked)
	}
}

// TestPublicSourceKey pins the bucket subject of each spelling of a source.
func TestPublicSourceKey(t *testing.T) {
	var zones zoneTable
	key := func(source string) string {
		t.Helper()
		got, err := zones.publicSourceKey(source)
		if err != nil {
			t.Fatalf("publicSourceKey(%q): %v", source, err)
		}
		return got
	}
	for _, tc := range []struct{ source, want string }{
		{"192.0.2.1:5000", "192.0.2.1"},
		{"192.0.2.1", "192.0.2.1"},
		{"[::ffff:192.0.2.1]:5000", "192.0.2.1"},
		{"2001:0db8:0:0:0:0:0:1", "2001:db8::1"},
		{"[2001:db8::1]", "2001:db8::1"},
		{"fe80::1", "fe80::1"},
		{"fe80::1%1", "fe80::1%1"},
		{"fe80::1%2", "fe80::1%2"},
		{"fe80::1%002", "fe80::1%2"},
		{"[fe80::1%2]:5000", "fe80::1%2"},
		{"[fe80::1%2]", "fe80::1%2"},
		{"example.com:443", "example.com"},
		{"example.com", "example.com"},
	} {
		if got := key(tc.source); got != tc.want {
			t.Errorf("publicSourceKey(%q) = %q, want %q", tc.source, got, tc.want)
		}
	}
	if key("fe80::1%1") == key("fe80::1%2") {
		t.Error("fe80::1 on links 1 and 2 share a key")
	}

	t.Run("a named zone is its interface index", func(t *testing.T) {
		lo, ok := loopbackInterface(t)
		if !ok {
			t.Skip("no loopback interface")
		}
		byIndex := key("fe80::1%" + strconv.Itoa(lo.Index))
		for _, source := range []string{"fe80::1%" + lo.Name, "[fe80::1%" + lo.Name + "]:5000"} {
			if got := key(source); got != byIndex {
				t.Errorf("publicSourceKey(%q) = %q, want %q", source, got, byIndex)
			}
		}
	})

	t.Run("a name no interface has is refused", func(t *testing.T) {
		// A peer keyed by its index (fe80::1%7) whose interface is gone
		// before an adapter's name for it is first looked up: the name is
		// refused, never a second, full bucket keyed by the name.
		var missing zoneTable
		missing.interfaces = func() ([]net.Interface, error) {
			return []net.Interface{{Index: 9, Name: "eth9"}}, nil
		}
		for _, source := range []string{"[fe80::1%eth7]:5000", "fe80::1%no-such-link0"} {
			got, err := missing.publicSourceKey(source)
			var zoneErr *zoneLookupError
			if !errors.As(err, &zoneErr) || !errors.Is(err, errZoneNoInterface) {
				t.Fatalf("publicSourceKey(%q) = %q, %v, want a *zoneLookupError for no interface", source, got, err)
			}
		}
	})

	t.Run("an older snapshot never replaces a newer index", func(t *testing.T) {
		// eth7 is recreated as index 17 while a read that started before
		// the recreation, and saw index 7, is still in flight.
		var zones zoneTable
		started, release := make(chan struct{}), make(chan struct{})
		zones.interfaces = func() ([]net.Interface, error) {
			close(started)
			<-release
			return []net.Interface{{Index: 7, Name: "eth7"}}, nil
		}
		done := make(chan string)
		go func() {
			got, _ := zones.publicSourceKey("fe80::1%eth7")
			done <- got
		}()
		<-started
		zones.mu.Lock()
		zones.interfaces = func() ([]net.Interface, error) {
			return []net.Interface{{Index: 17, Name: "eth7"}}, nil
		}
		zones.mu.Unlock()
		if got, err := zones.publicSourceKey("fe80::1%eth7"); err != nil || got != "fe80::1%17" {
			t.Fatalf("newer read: publicSourceKey = %q, %v, want fe80::1%%17", got, err)
		}
		close(release)
		if got := <-done; got != "fe80::1%17" {
			t.Fatalf("older read: publicSourceKey = %q, want the newer fe80::1%%17", got)
		}
		zones.interfaces = func() ([]net.Interface, error) { return nil, errors.New("netlink: no buffer space available") }
		if got, err := zones.publicSourceKey("fe80::1%eth7"); err != nil || got != "fe80::1%17" {
			t.Fatalf("failed lookup: publicSourceKey = %q, %v, want the newer fe80::1%%17", got, err)
		}
	})

	t.Run("a failed lookup keeps the learned index", func(t *testing.T) {
		var flaky zoneTable
		lookupErr := errors.New("netlink: no buffer space available")
		flaky.interfaces = func() ([]net.Interface, error) {
			return []net.Interface{{Index: 7, Name: "eth7"}}, nil
		}
		if got, err := flaky.publicSourceKey("fe80::1%eth7"); err != nil || got != "fe80::1%7" {
			t.Fatalf("publicSourceKey = %q, %v, want fe80::1%%7", got, err)
		}
		flaky.interfaces = func() ([]net.Interface, error) { return nil, lookupErr }
		if got, err := flaky.publicSourceKey("fe80::1%eth7"); err != nil || got != "fe80::1%7" {
			t.Fatalf("failed lookup: publicSourceKey = %q, %v, want the learned fe80::1%%7", got, err)
		}
		// Gone from the table, the name keeps the index it was learned with.
		flaky.interfaces = func() ([]net.Interface, error) { return nil, nil }
		if got, err := flaky.publicSourceKey("fe80::1%eth7"); err != nil || got != "fe80::1%7" {
			t.Fatalf("interface gone: publicSourceKey = %q, %v, want the learned fe80::1%%7", got, err)
		}
		// A name never learned is refused, never keyed by the name.
		flaky.interfaces = func() ([]net.Interface, error) { return nil, lookupErr }
		_, err := flaky.publicSourceKey("fe80::1%eth8")
		var zoneErr *zoneLookupError
		if !errors.As(err, &zoneErr) || zoneErr.zone != "eth8" || !errors.Is(err, lookupErr) {
			t.Fatalf("unlearned name on a failed lookup: err = %T(%v), want *zoneLookupError for eth8", err, err)
		}
	})
}

// loopbackInterface is a loopback interface of this host, if it has one.
func loopbackInterface(t *testing.T) (net.Interface, bool) {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil {
		return net.Interface{}, false
	}
	for _, ifi := range ifaces {
		if ifi.Flags&net.FlagLoopback != 0 && ifi.Name != "" {
			return ifi, true
		}
	}
	return net.Interface{}, false
}

// TestAdmit_NoPermissionDenied: a non-public method that declares no
// permission is denied, audited, and never reaches the authorizer.
func TestAdmit_NoPermissionDenied(t *testing.T) {
	authz := &mockAuthorizer{}
	logger := &mockAuditLogger{}
	m := newTestMiddleware(authz, WithAuditLogger(logger))

	err := m.Admit(aliceContext(), Call{Method: admitTestMethod, Transport: TransportREST})
	var np *NoPermissionError
	if !errors.As(err, &np) || np.Method != admitTestMethod {
		t.Fatalf("err = %T(%v), want *NoPermissionError naming %s", err, err, admitTestMethod)
	}
	if !errors.Is(err, auth.ErrUnauthorized) || ClassifyAuthError(err) != AuthFailureUnauthorized {
		t.Fatalf("err = %v is not classified as unauthorized", err)
	}
	if got := authz.calls.Load(); got != 0 {
		t.Fatalf("authorizer called %d times, want 0", got)
	}
	if len(logger.entries) != 1 || logger.entries[0].Result != audit.ResultDenied {
		t.Fatalf("audit entries = %+v, want one denial", logger.entries)
	}
}

// TestAdmit_NoPermissionAuditUnavailable: when the record of an unmapped
// method's denial cannot be written under the fail-closed default, the
// caller is told the audit is unavailable, not given an ordinary denial.
func TestAdmit_NoPermissionAuditUnavailable(t *testing.T) {
	authz := &mockAuthorizer{}
	m := newTestMiddleware(authz, WithAuditLogger(&mockAuditLogger{err: errors.New("disk full")}))

	err := m.Admit(aliceContext(), Call{Method: admitTestMethod, Transport: TransportREST})
	var gate *audit.GateError
	if !errors.As(err, &gate) {
		t.Fatalf("err = %T(%v), want *audit.GateError", err, err)
	}
	if got := ClassifyAuthError(err); got != AuthFailureAuditUnavailable {
		t.Fatalf("err = %v classified as %v, want AuthFailureAuditUnavailable", err, got)
	}
	if got := authz.calls.Load(); got != 0 {
		t.Fatalf("authorizer called %d times, want 0", got)
	}
}

// TestAdmit_AuditNamesMethodAndTransport: each record Admit causes names the
// method and the transport, a grant and a refusal alike; a decision made
// outside Admit carries neither.
func TestAdmit_AuditNamesMethodAndTransport(t *testing.T) {
	logger := &mockAuditLogger{}
	m := admitLimited(t, &mockAuthorizer{}, logger, permission.KVGet)
	call := Call{Method: admitTestMethod, Transport: TransportMCP, Permission: permission.KVGet}

	if err := m.Admit(aliceContext(), call); err != nil {
		t.Fatalf("granted call refused: %v", err)
	}
	requireRateLimited(t, m.Admit(aliceContext(), call))
	public := Call{Method: "/acme.widgets.v1.WidgetService/Ping", Transport: TransportREST, Permission: permission.KVGet, Public: true, Source: "192.0.2.9:1"}
	if err := m.Admit(context.Background(), public); err != nil {
		t.Fatalf("first public call refused: %v", err)
	}
	requireRateLimited(t, m.Admit(context.Background(), public))

	want := []struct {
		method    string
		transport Transport
		result    string
	}{
		{admitTestMethod, TransportMCP, audit.ResultSuccess},
		{admitTestMethod, TransportMCP, audit.ResultDenied},
		{public.Method, TransportREST, audit.ResultDenied},
	}
	if len(logger.entries) != len(want) {
		t.Fatalf("audit entries = %d, want %d", len(logger.entries), len(want))
	}
	for i, w := range want {
		e := logger.entries[i]
		if e.Metadata[admitMethodAuditKey] != w.method || e.Metadata[admitTransportAuditKey] != string(w.transport) || e.Result != w.result {
			t.Fatalf("entry %d = {%v %v}, want method %q transport %q result %v", i, e.Metadata, e.Result, w.method, w.transport, w.result)
		}
		if e.Resource != permission.KVGet.String() {
			t.Fatalf("entry %d resource = %q, want the permission %q", i, e.Resource, permission.KVGet)
		}
	}

	// A decision outside Admit is recorded as before, without the two fields.
	logger.entries = nil
	plain := newTestMiddleware(&mockAuthorizer{}, WithAuditLogger(logger))
	if err := plain.authorize(context.Background(), &auth.Identity{Subject: "bob", TenantID: "acme"}, permission.KVGet); err != nil {
		t.Fatalf("authorize: %v", err)
	}
	if len(logger.entries) != 1 {
		t.Fatalf("audit entries = %d, want 1", len(logger.entries))
	}
	if _, ok := logger.entries[0].Metadata[admitMethodAuditKey]; ok {
		t.Fatal("a decision outside Admit names a method")
	}
}

// TestAdmit_NoIdentityRefused: a non-public call with no identity is refused
// as unauthenticated before anything else runs, whatever its permission; a
// nil middleware (authentication disabled) admits.
func TestAdmit_NoIdentityRefused(t *testing.T) {
	authz := &mockAuthorizer{}
	logger := &mockAuditLogger{}
	m := newTestMiddleware(authz, WithAuditLogger(logger))

	for _, perm := range []permission.Permission{permission.KVGet, permission.IdentityGated, ""} {
		err := m.Admit(context.Background(), Call{Method: admitTestMethod, Transport: TransportUnix, Permission: perm})
		if !errors.Is(err, auth.ErrUnauthenticated) {
			t.Fatalf("permission %q: err = %v, want auth.ErrUnauthenticated", perm, err)
		}
	}
	if got := authz.calls.Load(); got != 0 {
		t.Fatalf("authorizer called %d times, want 0", got)
	}
	if len(logger.entries) != 0 {
		t.Fatalf("audit entries = %d, want 0: there is no one to attribute the refusal to", len(logger.entries))
	}

	var disabled *AuthMiddleware
	if err := disabled.Admit(context.Background(), Call{Method: admitTestMethod, Permission: permission.KVGet}); err != nil {
		t.Fatalf("nil middleware refused: %v", err)
	}
}
