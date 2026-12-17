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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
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

// TestPendingAdminCompleter_NoRecordEnrolledAdmitsUnboundOnFirstRead: under
// "enrolled" an unbound account is admitted by the first read, so a missing
// record asks for no second one.
func TestPendingAdminCompleter_NoRecordEnrolledAdmitsUnboundOnFirstRead(t *testing.T) {
	m := &AuthMiddleware{pendingCompleter: &recordingCompleter{}, pendingAdmins: newPendingStore(t), bindingPolicy: auth.MTLSBindingEnrolled}
	cert := mintCert(t, "alice", "acme", nil, "")
	if m.completePendingAdmin(mtlsContext(cert), "acme", &user.User{Username: "alice"}, nil) {
		t.Fatal("an unbound account the enrolled posture admits was read again")
	}
	if !m.completePendingAdmin(mtlsContext(cert), "acme", nil, &user.UserNotFoundError{}) {
		t.Fatal("a certificate naming no account was not read again once the record was gone")
	}
}
