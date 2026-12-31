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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// consumedBeforeGet is a pending store whose first Get runs, before it reads,
// a completion that finishes the record -- the account and its binding
// written, then the record deleted -- between the middleware's account
// lookup and its read of the record.
type consumedBeforeGet struct {
	tenantadmin.Store
	complete func(ctx context.Context)
}

func (s *consumedBeforeGet) Get(ctx context.Context, tenantID string) (*tenantadmin.Pending, error) {
	if c := s.complete; c != nil {
		s.complete = nil
		c(ctx)
	}
	return s.Store.Get(ctx, tenantID)
}

// TestPendingAdminCompleter_RecordConsumedAfterTheLookupAdmitsBoundAccount is
// go-qrdb#2425: the admin's lookup read the store before onboarding's own
// completion finished -- no account yet, or one not yet bound -- and that
// completion deleted the record before the middleware read it. The record's
// absence is read after the binding was written, so the account is read once
// more and the admin is admitted; before the fix it was refused.
func TestPendingAdminCompleter_RecordConsumedAfterTheLookupAdmitsBoundAccount(t *testing.T) {
	for name, accountFirst := range map[string]bool{"no account yet": false, "account not yet bound": true} {
		t.Run(name, func(t *testing.T) {
			svc := newRealUserStore(t)
			inner := newPendingStore(t)
			admin := mintCert(t, "alice", "acme", nil, "")
			pendingFor(t, inner, "acme", "alice", admin)
			var u *user.User
			if accountFirst {
				u = createUser(t, svc, "acme", "alice", []string{"admin"})
			}
			store := &consumedBeforeGet{Store: inner, complete: func(ctx context.Context) {
				if u == nil {
					u = createUser(t, svc, "acme", "alice", []string{"admin"})
				}
				enroll(t, svc, u.ID, admin)
				p, err := inner.Get(ctx, "acme")
				if err != nil || p == nil {
					t.Fatalf("pending Get = %v, %v", p, err)
				}
				if ok, err := inner.Delete(ctx, "acme", p); err != nil || !ok {
					t.Fatalf("pending Delete = %v, %v", ok, err)
				}
			}}
			c := &recordingCompleter{}

			_, identity, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(admin))
			if err != nil {
				t.Fatalf("admin refused although a completion bound its account before the record was read: %v", err)
			}
			if identity.TenantID != "acme" || identity.Username != "alice" || identity.UserID != u.ID {
				t.Fatalf("identity = %+v, want acme/alice as user %d", identity, u.ID)
			}
			if got := c.called(); len(got) != 0 {
				t.Fatalf("completer called %v for a record already consumed", got)
			}
		})
	}
}

// TestPendingAdminCompleter_NoRecordStillRefusesUnboundAccount: with no
// pending record, an account with no binding is read once more under
// "required" and, still unbound, refused as before.
func TestPendingAdminCompleter_NoRecordStillRefusesUnboundAccount(t *testing.T) {
	svc := newRealUserStore(t)
	createUser(t, svc, "acme", "alice", []string{"admin"})
	cert := mintCert(t, "alice", "acme", nil, "")
	c := &recordingCompleter{}

	_, _, err := completerMiddleware(svc, newPendingStore(t), c).authenticate(mtlsContext(cert))
	var req *CertBindingRequiredError
	if !errors.As(err, &req) || !req.AccountResolved {
		t.Fatalf("err = %v, want *CertBindingRequiredError for the resolved, unbound account", err)
	}
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v with no pending record", got)
	}
}

// TestPendingAdminCompleter_NoRecordEnrolledReadsATenantAccountAgain: a node
// set to "enrolled" refuses an unbound account of a tenant all the same, so a
// missing record asks for a second read of it; an account of the system tenant
// is read once.
func TestPendingAdminCompleter_NoRecordEnrolledReadsATenantAccountAgain(t *testing.T) {
	m := &AuthMiddleware{pendingCompleter: &recordingCompleter{}, pendingAdmins: newPendingStore(t), bindingPolicy: auth.MTLSBindingEnrolled}
	cert := mintCert(t, "alice", "acme", nil, "")
	if !m.completePendingAdmin(mtlsContext(cert), "acme", &user.User{Username: "alice"}, nil) {
		t.Fatal("an unbound account of a tenant was not read again once the record was gone")
	}
	if m.completePendingAdmin(mtlsContext(cert), tenantid.System, &user.User{Username: "alice"}, nil) {
		t.Fatal("an unbound account of the system tenant was read again")
	}
	if !m.completePendingAdmin(mtlsContext(cert), "acme", nil, &user.UserNotFoundError{}) {
		t.Fatal("a certificate naming no account was not read again once the record was gone")
	}
}
