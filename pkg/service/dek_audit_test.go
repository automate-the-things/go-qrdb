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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/dek/dektest"
)

// destroyTrail keeps the events it is given; a cancelled context is refused,
// as a store-backed trail refuses it.
type destroyTrail struct {
	refusingAuditLogger
	events []audit.AuditEvent
}

func (l *destroyTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.events = append(l.events, ev)
	return nil
}

// auditedDEKService records the destroys over provider to logger.
func auditedDEKService(t *testing.T, provider dek.Provider, logger audit.AuditLogger, policy audit.FailurePolicy) *DEKService {
	t.Helper()
	svc, err := NewDEKService(provider, WithDEKAudit(logger, policy))
	if err != nil {
		t.Fatalf("NewDEKService: %v", err)
	}
	return svc
}

func assertDestroyEvent(t *testing.T, ev audit.AuditEvent, outcome string, erased bool) {
	t.Helper()
	if ev.Action != "dek.key_destroy" || ev.Resource != "dek" || ev.TenantID != "acme" || ev.Outcome != outcome {
		t.Errorf("event = %+v, want acme's dek.key_destroy with outcome %q", ev, outcome)
	}
	if ev.Attributes["key_name"] != "orders" {
		t.Errorf("attributes = %v, want the key name", ev.Attributes)
	}
	if got, ok := ev.Attributes["earlier_revisions"]; ok != erased || (ok && got != "removed") {
		t.Errorf("attributes = %v, want earlier_revisions removed = %v", ev.Attributes, erased)
	}
}

func TestDEKServiceDestroyKeyIsRecorded(t *testing.T) {
	for name, tc := range map[string]struct {
		provider dek.Provider
		erased   bool
	}{
		"software keyring": {newTestDEKService(t).provider, true},
		// A device makes no statement about the revisions of its own records.
		"device": {dektest.New(), false},
	} {
		t.Run(name, func(t *testing.T) {
			trail := &destroyTrail{}
			svc := auditedDEKService(t, tc.provider, trail, audit.FailClosed)
			ctx := auth.WithIdentity(asTenant("acme"), &auth.Identity{TenantID: "acme", Subject: "alice"})
			if _, err := svc.CreateKey(ctx, "", "orders"); err != nil {
				t.Fatalf("CreateKey: %v", err)
			}
			if _, err := svc.DestroyKey(ctx, "", "orders"); err != nil {
				t.Fatalf("DestroyKey: %v", err)
			}
			if len(trail.events) != 2 {
				t.Fatalf("recorded %+v, want the permitted and the outcome record", trail.events)
			}
			assertDestroyEvent(t, trail.events[0], audit.OutcomePermitted, false)
			assertDestroyEvent(t, trail.events[1], audit.OutcomeSuccess, tc.erased)
			for _, ev := range trail.events {
				if ev.Actor != "alice" {
					t.Errorf("actor = %q, want alice", ev.Actor)
				}
			}
		})
	}
}

// A destroy that fails is recorded as failed and says nothing of revisions,
// also when the request's context is gone by then.
func TestDEKServiceFailedDestroyKeyIsRecordedAsFailed(t *testing.T) {
	trail := &destroyTrail{}
	svc := auditedDEKService(t, newTestDEKService(t).provider, trail, audit.FailClosed)
	if _, err := svc.DestroyKey(asTenant("acme"), "", "orders"); !errors.Is(err, dek.ErrUnknownKey) {
		t.Fatalf("DestroyKey of an unknown key = %v, want dek.ErrUnknownKey", err)
	}
	if len(trail.events) != 2 {
		t.Fatalf("recorded %+v, want two records", trail.events)
	}
	assertDestroyEvent(t, trail.events[1], audit.OutcomeFailure+":destroy-failed", false)

	ctx, cancel := context.WithCancel(asTenant("acme"))
	settle, err := svc.beginDestroyAudit(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("beginDestroyAudit: %v", err)
	}
	cancel()
	settle(context.Canceled)
	if len(trail.events) != 4 {
		t.Fatalf("a cancelled request left no outcome record: %+v", trail.events)
	}
	assertDestroyEvent(t, trail.events[3], audit.OutcomeFailure+":destroy-failed", false)
}

// A trail that cannot be written refuses the destroy under FailClosed, with
// the key left working, and lets it through under FailOpen.
func TestDEKServiceDestroyKeyFollowsTheAuditFailurePolicy(t *testing.T) {
	ctx := asTenant("acme")
	provider := newTestDEKService(t).provider
	logger := &refusingAuditLogger{err: errors.New("disk full")}

	closed := auditedDEKService(t, provider, logger, audit.FailClosed)
	if _, err := closed.CreateKey(ctx, "", "orders"); err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	var gate *audit.GateError
	if _, err := closed.DestroyKey(ctx, "", "orders"); !errors.As(err, &gate) {
		t.Fatalf("DestroyKey with no trail = %v, want *audit.GateError", err)
	}
	if st, err := closed.Status(ctx, "", "orders"); err != nil || st.DestroyedAt != nil {
		t.Fatalf("Status after the refused destroy = %+v, %v; want the key intact", st, err)
	}

	open := auditedDEKService(t, provider, logger, audit.FailOpen)
	if st, err := open.DestroyKey(ctx, "", "orders"); err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey under FailOpen = %+v, %v", st, err)
	}
}

func TestDEKServiceDestroyKeyWithoutATrail(t *testing.T) {
	ctx := asTenant("acme")
	svc := auditedDEKService(t, newTestDEKService(t).provider, nil, audit.FailClosed)
	if _, err := svc.CreateKey(ctx, "", "orders"); err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	if st, err := svc.DestroyKey(ctx, "", "orders"); err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey = %+v, %v", st, err)
	}
}
