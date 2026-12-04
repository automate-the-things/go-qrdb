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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// ceremonyIdentity is the identity Node.TenantServiceContext mints: a
// service principal inside tenant acme, marked as a tenant service ceremony.
func ceremonyIdentity() *auth.Identity {
	return auth.NewTenantServiceCeremony("tenant-service", "acme", []string{string(permission.UsersRead)})
}

// TestCeremony_NeverServedUnaudited: a ceremony decision with no audit
// logger, or with a logger whose write fails under a fail-open policy, is
// refused with an *audit.GateError; the no-logger cause is a
// *CeremonyUnauditedError.
func TestCeremony_NeverServedUnaudited(t *testing.T) {
	t.Run("no logger", func(t *testing.T) {
		authz := &mockAuthorizer{}
		m := New(authz)
		err := m.authorize(context.Background(), ceremonyIdentity(), permission.UsersRead)
		var gate *audit.GateError
		if !errors.As(err, &gate) {
			t.Fatalf("authorize = %v, want *audit.GateError", err)
		}
		var unaudited *CeremonyUnauditedError
		if !errors.As(err, &unaudited) {
			t.Fatalf("authorize = %v, want *CeremonyUnauditedError as the cause", err)
		}
	})
	t.Run("fail-open write failure", func(t *testing.T) {
		writeErr := errors.New("disk full")
		sink := &mockAuditLogger{err: writeErr}
		m := New(&mockAuthorizer{}, WithAuditLogger(sink), WithAuditFailurePolicy(audit.FailOpen))
		err := m.authorize(context.Background(), ceremonyIdentity(), permission.UsersRead)
		var gate *audit.GateError
		if !errors.As(err, &gate) || !errors.Is(err, writeErr) {
			t.Fatalf("authorize = %v, want *audit.GateError wrapping the write failure", err)
		}
		if sink.calls.Load() != 1 {
			t.Fatalf("%d audit writes, want 1", sink.calls.Load())
		}
	})
}

// TestCeremony_DecisionIsMarked: an allowed ceremony decision is recorded
// with the ceremony marker.
func TestCeremony_DecisionIsMarked(t *testing.T) {
	sink := &mockAuditLogger{}
	m := New(&mockAuthorizer{}, WithAuditLogger(sink))
	if err := m.authorize(context.Background(), ceremonyIdentity(), permission.UsersRead); err != nil {
		t.Fatalf("authorize = %v, want allowed", err)
	}
	if len(sink.entries) != 1 {
		t.Fatalf("%d audit records, want 1", len(sink.entries))
	}
	if got := sink.entries[0].Metadata[auth.PrincipalKindMetadataKey]; got != auth.TenantServiceCeremonyKind {
		t.Fatalf("principal kind = %q, want %q", got, auth.TenantServiceCeremonyKind)
	}
}

// TestAuditCeremonyRefusal_RecordsMarkerMethodAndReason: the refusal record
// is a denial in the identity's tenant carrying the marker, the method and
// the refusal's reason.
func TestAuditCeremonyRefusal_RecordsMarkerMethodAndReason(t *testing.T) {
	sink := &mockAuditLogger{}
	m := New(&mockAuthorizer{}, WithAuditLogger(sink))
	id := ceremonyIdentity()
	refusal := &auth.CeremonyOperationRefusedError{Method: "UpdateUser"}
	if err := m.AuditCeremonyRefusal(context.Background(), id, "UpdateUser", refusal); err != nil {
		t.Fatalf("AuditCeremonyRefusal = %v, want nil", err)
	}
	if len(sink.entries) != 1 {
		t.Fatalf("%d audit records, want 1", len(sink.entries))
	}
	e := sink.entries[0]
	if e.Subject != id.Subject || e.TenantID != "acme" || e.Result != audit.ResultDenied ||
		e.Action != "auth.ceremony" || e.Resource != "UpdateUser" {
		t.Fatalf("record = %s/%s/%s/%s/%s, want %s/acme/%s/auth.ceremony/UpdateUser",
			e.Subject, e.TenantID, e.Result, e.Action, e.Resource, id.Subject, audit.ResultDenied)
	}
	if e.Metadata[auth.PrincipalKindMetadataKey] != auth.TenantServiceCeremonyKind {
		t.Errorf("principal kind = %q, want %q", e.Metadata[auth.PrincipalKindMetadataKey], auth.TenantServiceCeremonyKind)
	}
	if e.Metadata["method"] != "UpdateUser" {
		t.Errorf("method = %q, want UpdateUser", e.Metadata["method"])
	}
	if e.Metadata["reason"] != refusal.Error() {
		t.Errorf("reason = %q, want %q", e.Metadata["reason"], refusal.Error())
	}
}

// TestAuditCeremonyRefusal_NilIdentityAndReason: with no identity the
// record names the anonymous actor, and with no refusal it carries no
// reason.
func TestAuditCeremonyRefusal_NilIdentityAndReason(t *testing.T) {
	sink := &mockAuditLogger{}
	m := New(&mockAuthorizer{}, WithAuditLogger(sink))
	if err := m.AuditCeremonyRefusal(context.Background(), nil, "GetUser", nil); err != nil {
		t.Fatalf("AuditCeremonyRefusal = %v, want nil", err)
	}
	e := sink.entries[0]
	if e.Subject != anonymousActor || e.TenantID != "" {
		t.Errorf("record = %s/%q, want %s with no tenant", e.Subject, e.TenantID, anonymousActor)
	}
	if _, ok := e.Metadata["reason"]; ok {
		t.Errorf("metadata = %v, want no reason", e.Metadata)
	}
}

// TestAuditCeremonyRefusal_Unrecorded: a nil middleware or one with no
// logger reports *CeremonyUnauditedError, and a failed write reports the
// write's error, each wrapped in an *audit.GateError.
func TestAuditCeremonyRefusal_Unrecorded(t *testing.T) {
	refusal := errors.New("refused")
	for name, m := range map[string]*AuthMiddleware{
		"nil middleware": nil,
		"no logger":      New(&mockAuthorizer{}),
	} {
		err := m.AuditCeremonyRefusal(context.Background(), ceremonyIdentity(), "GetUser", refusal)
		var gate *audit.GateError
		var unaudited *CeremonyUnauditedError
		if !errors.As(err, &gate) || !errors.As(err, &unaudited) {
			t.Errorf("%s: AuditCeremonyRefusal = %v, want *audit.GateError wrapping *CeremonyUnauditedError", name, err)
		}
	}

	writeErr := errors.New("disk full")
	m := New(&mockAuthorizer{}, WithAuditLogger(&mockAuditLogger{err: writeErr}), WithAuditFailurePolicy(audit.FailOpen))
	err := m.AuditCeremonyRefusal(context.Background(), ceremonyIdentity(), "GetUser", refusal)
	var gate *audit.GateError
	if !errors.As(err, &gate) || !errors.Is(err, writeErr) {
		t.Fatalf("failed write: AuditCeremonyRefusal = %v, want *audit.GateError wrapping the write failure", err)
	}
}

func TestCeremonyUnauditedError_Message(t *testing.T) {
	want := "auth/middleware: no audit logger is wired, and a tenant service ceremony call is never served unaudited"
	if got := (&CeremonyUnauditedError{}).Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
