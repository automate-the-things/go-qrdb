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

package embedded

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ceremonySink is an audit logger that records every entry and fails each
// write with err when err is set.
type ceremonySink struct {
	entries []*audit.Entry
	err     error
}

func (s *ceremonySink) Log(_ context.Context, e *audit.Entry) error {
	s.entries = append(s.entries, e)
	return s.err
}

func (s *ceremonySink) Close() error { return nil }

var errCeremonyLifetime = errors.New("ceremony context past its lifetime")

// ceremonyCtx is a ceremony context in tenant acme holding perms, with
// check as its ceremony check when check is set.
func ceremonyAuditCtx(perms []string, check auth.CeremonyCheck) context.Context {
	id := auth.NewTenantServiceCeremony("xkms", "acme", perms)
	ctx := auth.WithIdentity(acmeCtx(), id)
	if check != nil {
		ctx = auth.WithCeremonyCheck(ctx, check)
	}
	return ctx
}

// ceremonyRefusals is each way ceremonyAdmit refuses a ceremony call.
func ceremonyRefusals() map[string]struct {
	ctx    context.Context
	method string
} {
	all := []string{"users:read", "users:enable", "users:record_login"}
	return map[string]struct {
		ctx    context.Context
		method string
	}{
		"method outside the set": {ceremonyAuditCtx(all, nil), "UpdateUser"},
		"grant not held":         {ceremonyAuditCtx([]string{"users:read"}, nil), "ActivatePending"},
		"past its lifetime": {ceremonyAuditCtx(all, func(context.Context) error {
			return errCeremonyLifetime
		}), "GetUser"},
		"tenant overridden": {tenant.WithTenantID(ceremonyAuditCtx(all, nil), "globex"), "GetUser"},
	}
}

// TestCeremonyRefused_EveryRefusalIsAudited: each refusal reaches the audit
// trail as a denial carrying the ceremony marker, the method and the reason,
// and the caller sees the refusal alone.
func TestCeremonyRefused_EveryRefusalIsAudited(t *testing.T) {
	for name, tc := range ceremonyRefusals() {
		t.Run(name, func(t *testing.T) {
			sink := &ceremonySink{}
			mw := authmw.New(&recordingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuditLogger(sink))
			tr, d := newBinderTransport(t, WithAuthMiddleware(mw))
			_, err := tr.admit(tc.ctx, tc.method)
			if err == nil {
				t.Fatalf("admit(%s) = nil, want a refusal", tc.method)
			}
			var gate *audit.GateError
			if errors.As(err, &gate) {
				t.Fatalf("admit(%s) = %v; a recorded refusal carries no audit error", tc.method, err)
			}
			if len(sink.entries) != 1 {
				t.Fatalf("%d audit records, want 1", len(sink.entries))
			}
			e := sink.entries[0]
			if e.Result != audit.ResultDenied || e.TenantID != "acme" || e.Resource != tc.method {
				t.Errorf("record = %s/%s/%s, want %s/acme/%s", e.Result, e.TenantID, e.Resource, audit.ResultDenied, tc.method)
			}
			if e.Metadata[auth.PrincipalKindMetadataKey] != auth.TenantServiceCeremonyKind ||
				e.Metadata["method"] != tc.method || e.Metadata["reason"] != err.Error() {
				t.Errorf("metadata = %v, want the marker, method %s and reason %q", e.Metadata, tc.method, err.Error())
			}
			if got := d.handlerCalls(); got != 0 {
				t.Fatalf("handlers reached = %d, want 0", got)
			}
		})
	}
}

// TestCeremonyRefused_Unrecorded: with no auth middleware, a middleware with
// no logger, or a write that fails, the call is still refused, and the
// refusal is joined with the reason it went unrecorded.
func TestCeremonyRefused_Unrecorded(t *testing.T) {
	writeErr := errors.New("disk full")
	for name, opts := range map[string][]Option{
		"no auth middleware": nil,
		"no logger":          {WithAuthMiddleware(authmw.New(&recordingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t))))},
		"failed write": {WithAuthMiddleware(authmw.New(&recordingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
			authmw.WithAuditLogger(&ceremonySink{err: writeErr}), authmw.WithAuditFailurePolicy(audit.FailOpen)))},
	} {
		t.Run(name, func(t *testing.T) {
			tr, _ := newBinderTransport(t, opts...)
			ctx := ceremonyAuditCtx([]string{"users:read", "users:enable", "users:record_login"}, nil)
			_, err := tr.admit(ctx, "UpdateUser")
			var refused *auth.CeremonyOperationRefusedError
			if !errors.As(err, &refused) {
				t.Fatalf("admit = %v, want *auth.CeremonyOperationRefusedError", err)
			}
			var gate *audit.GateError
			if !errors.As(err, &gate) {
				t.Fatalf("admit = %v, want the unrecorded refusal's *audit.GateError joined", err)
			}
			if name == "failed write" {
				if !errors.Is(err, writeErr) {
					t.Fatalf("admit = %v, want the write failure joined", err)
				}
				return
			}
			var unaudited *authmw.CeremonyUnauditedError
			if !errors.As(err, &unaudited) {
				t.Fatalf("admit = %v, want *authmw.CeremonyUnauditedError joined", err)
			}
		})
	}
}

// TestCeremonyRefused_OtherCallersUnaudited: a refusal of a caller that is
// not a ceremony identity, or of a nil context, is returned as it is.
func TestCeremonyRefused_OtherCallersUnaudited(t *testing.T) {
	sink := &ceremonySink{}
	mw := authmw.New(&recordingAuthorizer{}, authmw.WithAuditLogger(sink))
	tr, _ := newBinderTransport(t, WithAuthMiddleware(mw))
	refusal := errors.New("refused")
	plain := auth.WithIdentity(acmeCtx(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	for _, ctx := range []context.Context{nil, acmeCtx(), plain} {
		if err := tr.ceremonyRefused(ctx, "GetUser", refusal); err != refusal { //nolint:errorlint // identity is the assertion
			t.Errorf("ceremonyRefused = %v, want the refusal unchanged", err)
		}
	}
	if len(sink.entries) != 0 {
		t.Fatalf("%d audit records, want none", len(sink.entries))
	}
}

func TestRecordLoginTime_ServerTime(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.FixedZone("x", 3600))
	past := now.Add(-time.Hour)
	for name, tc := range map[string]struct{ at, want time.Time }{
		"zero":   {time.Time{}, now.UTC()},
		"future": {now.Add(time.Hour), now.UTC()},
		"now":    {now, now.UTC()},
		"past":   {past, past.UTC()},
	} {
		if got := recordLoginTime(tc.at, now); !got.Equal(tc.want) || got.Location() != time.UTC {
			t.Errorf("%s: recordLoginTime = %v, want %v in UTC", name, got, tc.want)
		}
	}
}

// recordLoginTransport is a transport whose user store holds one account in
// lifecycle and captures the LastAuth RecordLogin writes.
func recordLoginTransport(t *testing.T, lifecycle user.Lifecycle, written **time.Time) *Transport {
	t.Helper()
	svc := &mockUserServicer{
		getUserFn: func(_ context.Context, id uint64) (*user.User, error) {
			return &user.User{ID: id, TenantID: "acme", Lifecycle: lifecycle}, nil
		},
		updateUserFn: func(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
			*written = req.LastAuth
			return &user.User{ID: req.ID}, nil
		},
	}
	tr, _ := newBinderTransport(t, WithUserService(svc))
	return tr
}

// TestRecordLogin_UsesServerTime: no time records now, and a future time is
// clamped to now.
func TestRecordLogin_UsesServerTime(t *testing.T) {
	for name, at := range map[string]time.Time{
		"zero":   {},
		"future": time.Now().Add(24 * time.Hour),
	} {
		var written *time.Time
		tr := recordLoginTransport(t, user.LifecycleActive, &written)
		before := time.Now()
		if err := tr.RecordLogin(acmeCtx(), 7, at); err != nil {
			t.Fatalf("%s: RecordLogin = %v", name, err)
		}
		after := time.Now()
		if written == nil {
			t.Fatalf("%s: no LastAuth written", name)
		}
		if written.Before(before.Add(-time.Second)) || written.After(after) {
			t.Errorf("%s: LastAuth = %v, want the server time in [%v, %v]", name, *written, before, after)
		}
	}
}

// TestRecordLogin_ActiveAccountOnly: a past time is kept, and an account
// that is not active is refused with nothing written.
func TestRecordLogin_ActiveAccountOnly(t *testing.T) {
	var written *time.Time
	past := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := recordLoginTransport(t, user.LifecycleActive, &written).RecordLogin(acmeCtx(), 7, past); err != nil {
		t.Fatalf("RecordLogin = %v", err)
	}
	if written == nil || !written.Equal(past) {
		t.Fatalf("LastAuth = %v, want %v", written, past)
	}

	written = nil
	err := recordLoginTransport(t, user.LifecyclePending, &written).RecordLogin(acmeCtx(), 7, past)
	var notActive *transport.AccountNotActiveError
	if !errors.As(err, &notActive) {
		t.Fatalf("RecordLogin of a pending account = %v, want *transport.AccountNotActiveError", err)
	}
	if written != nil {
		t.Fatalf("LastAuth = %v written for a pending account, want nothing", *written)
	}
}
