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
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// recordingCompleter is a PendingAdminCompleter that records the tenants it
// is asked to complete. With write set it does what the node's completion
// does (writes the account and binds the onboarded certificate); err is what
// it answers.
type recordingCompleter struct {
	mu    sync.Mutex
	calls []string
	write func(tenantID string)
	err   error
}

func (r *recordingCompleter) CompletePendingTenantAdminOnce(_ context.Context, tenantID string) error {
	r.mu.Lock()
	r.calls = append(r.calls, tenantID)
	r.mu.Unlock()
	if r.write != nil {
		r.write(tenantID)
	}
	return r.err
}

func (r *recordingCompleter) called() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// pendingFor records tenantID's pending first admin username, onboarded with
// the key of ck.
func pendingFor(t *testing.T, store tenantadmin.Store, tenantID, username string, ck certKey) {
	t.Helper()
	if err := store.Create(context.Background(), tenantID, &tenantadmin.Pending{
		Username:   username,
		Thumbprint: user.ComputeSPKIThumbprint(ck.cert),
	}); err != nil {
		t.Fatalf("pending Create(%s): %v", tenantID, err)
	}
}

// anyTenantPending is a PendingTenantAdmins answering p for every tenant.
type anyTenantPending struct{ p *tenantadmin.Pending }

func (a anyTenantPending) Get(context.Context, string) (*tenantadmin.Pending, error) {
	return a.p, nil
}

// writesAdmin is a completer write that creates username in tenantID and
// binds ck, as the node's one-shot completion does.
func writesAdmin(t *testing.T, svc user.UserServicer, username string, ck certKey) func(string) {
	return func(tenantID string) {
		u := createUser(t, svc, tenantID, username, []string{"admin"})
		enroll(t, svc, u.ID, ck)
	}
}

func completerMiddleware(svc user.UserServicer, pending PendingTenantAdmins, c PendingAdminCompleter) *AuthMiddleware {
	return completerMiddlewareUnder(auth.MTLSBindingRequired, svc, pending, c)
}

// completerMiddlewareUnder is completerMiddleware on a node set to policy.
func completerMiddlewareUnder(policy auth.MTLSBindingPolicy, svc user.UserServicer, pending PendingTenantAdmins, c PendingAdminCompleter) *AuthMiddleware {
	return mtlsMiddleware(svc, WithPendingTenantAdmins(pending), WithPendingAdminCompleter(c), WithMTLSBindingPolicy(policy))
}

// The onboarded certificate, presented before the account exists, completes
// that tenant's pending admin and is admitted on the same request, whatever
// the node's binding policy is.
func TestPendingAdminCompleter_OnboardedCertCompletesAndIsAdmitted(t *testing.T) {
	for _, policy := range []auth.MTLSBindingPolicy{auth.MTLSBindingRequired, auth.MTLSBindingEnrolled} {
		t.Run(policy.String(), func(t *testing.T) {
			svc := newRealUserStore(t)
			store := newPendingStore(t)
			admin := mintCert(t, "alice", "acme", nil, "")
			pendingFor(t, store, "acme", "alice", admin)
			c := &recordingCompleter{write: writesAdmin(t, svc, "alice", admin)}

			_, identity, err := completerMiddlewareUnder(policy, svc, store, c).authenticate(mtlsContext(admin))
			if err != nil {
				t.Fatalf("onboarded admin refused: %v", err)
			}
			if identity.TenantID != "acme" || identity.Username != "alice" {
				t.Fatalf("identity = %s/%s, want acme/alice", identity.TenantID, identity.AccountName())
			}
			if got := c.called(); len(got) != 1 || got[0] != "acme" {
				t.Fatalf("completer calls = %v, want [acme]", got)
			}
		})
	}
}

// (a) A certificate whose SPKI differs from the pending record's never runs
// the completion, and the request is refused under binding policy required.
func TestPendingAdminCompleter_OtherSPKINeverCompletes(t *testing.T) {
	svc := newRealUserStore(t)
	store := newPendingStore(t)
	pendingFor(t, store, "acme", "alice", mintCert(t, "alice", "acme", nil, ""))
	presented := mintCert(t, "alice", "acme", nil, "") // same name, other key
	c := &recordingCompleter{write: writesAdmin(t, svc, "alice", presented)}

	if _, _, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(presented)); err == nil {
		t.Fatal("a certificate other than the onboarded one was admitted")
	}
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v for a certificate the pending record does not name", got)
	}
}

// (b) An identity of tenant B presenting tenant A's onboarded key never
// completes A's pending admin: the completion is only ever asked for the
// identity's own tenant.
func TestPendingAdminCompleter_OtherTenantNeverCompletes(t *testing.T) {
	svc := newRealUserStore(t)
	store := newPendingStore(t)
	acmeAdmin := mintCert(t, "alice", "acme", nil, "")
	pendingFor(t, store, "acme", "alice", acmeAdmin)
	// Same key, so the same SPKI, under tenant beta.
	asBeta := mintCert(t, "alice", "beta", acmeAdmin.key, "")
	c := &recordingCompleter{}

	if _, _, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(asBeta)); err == nil {
		t.Fatal("tenant beta's identity was admitted with no account")
	}
	for _, tid := range c.called() {
		if tid != "beta" {
			t.Fatalf("completer called for tenant %q from a tenant beta identity", tid)
		}
	}
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v: beta has no pending admin", got)
	}

	// Beta with a pending record of its own for another key still does not
	// reach acme's.
	pendingFor(t, store, "beta", "alice", mintCert(t, "alice", "beta", nil, ""))
	if _, _, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(asBeta)); err == nil {
		t.Fatal("tenant beta's identity was admitted with no account")
	}
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v for a key beta's pending record does not name", got)
	}
}

// (c) A system-tenant identity never runs the completion, even for a
// certificate a pending record under the system tenant would name.
func TestPendingAdminCompleter_SystemTenantNeverCompletes(t *testing.T) {
	svc := newRealUserStore(t)
	admin := mintCert(t, "root", tenantid.System, nil, "")
	// The real store refuses a system tenant record; this one answers a
	// record naming the presented key for every tenant, so only the
	// middleware's own exclusion keeps the completion from running.
	store := anyTenantPending{p: &tenantadmin.Pending{Username: "root", Thumbprint: user.ComputeSPKIThumbprint(admin.cert)}}
	c := &recordingCompleter{write: writesAdmin(t, svc, "root", admin)}

	_, _, _ = completerMiddleware(svc, store, c).authenticate(mtlsContext(admin))
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v for a system tenant identity", got)
	}
	if completerMiddleware(svc, store, c).completePendingAdmin(mtlsContext(admin), "", nil, &user.UserNotFoundError{}) {
		t.Fatal("the empty (system) tenant id ran the completion")
	}
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v for the empty (system) tenant id", got)
	}
}

// (d) A completion that fails leaves the request refused: it is never
// admitted on the strength of the attempt.
func TestPendingAdminCompleter_CompleterErrorRefuses(t *testing.T) {
	for name, write := range map[string]bool{"nothing written": false, "account without binding": true} {
		t.Run(name, func(t *testing.T) {
			svc := newRealUserStore(t)
			store := newPendingStore(t)
			admin := mintCert(t, "alice", "acme", nil, "")
			pendingFor(t, store, "acme", "alice", admin)
			c := &recordingCompleter{err: errors.New("home group unreachable")}
			if write {
				c.write = func(tenantID string) { createUser(t, svc, tenantID, "alice", []string{"admin"}) }
			}

			if _, _, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(admin)); err == nil {
				t.Fatal("request admitted although the completion failed")
			}
			if got := c.called(); len(got) != 1 || got[0] != "acme" {
				t.Fatalf("completer calls = %v, want [acme]", got)
			}
		})
	}
}

// A completion that fails because onboarding's own completion raced it and
// wrote the account first: the account read once more is the bound admin's,
// judged by the binding check like any other, so the admin is admitted with
// its account (never without one).
func TestPendingAdminCompleter_CompleterErrorAfterRacingCompletionAdmitsBoundAccount(t *testing.T) {
	svc := newRealUserStore(t)
	store := newPendingStore(t)
	admin := mintCert(t, "alice", "acme", nil, "")
	pendingFor(t, store, "acme", "alice", admin)
	c := &recordingCompleter{write: writesAdmin(t, svc, "alice", admin), err: errors.New("user: not found")}

	_, identity, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(admin))
	if err != nil {
		t.Fatalf("admin refused although its bound account exists: %v", err)
	}
	if identity.TenantID != "acme" || identity.Username != "alice" || identity.Subject == "" {
		t.Fatalf("identity = %+v, want acme/alice with its account", identity)
	}
}

// (e) A pending store whose Get fails never runs the completion, and the
// lookup's own error stands.
func TestPendingAdminCompleter_PendingStoreErrorKeepsOriginalError(t *testing.T) {
	svc := newRealUserStore(t)
	admin := mintCert(t, "alice", "acme", nil, "")
	pending := &erroringPendingStore{err: errors.New("pending store down")}
	c := &recordingCompleter{write: writesAdmin(t, svc, "alice", admin)}

	_, _, want := mtlsMiddleware(svc, WithPendingTenantAdmins(pending),
		WithMTLSBindingPolicy(auth.MTLSBindingRequired)).authenticate(mtlsContext(admin))
	if want == nil {
		t.Fatal("baseline: a certificate naming no account was admitted")
	}
	_, _, err := completerMiddleware(svc, pending, c).authenticate(mtlsContext(admin))
	if err == nil {
		t.Fatal("request admitted although the pending store failed")
	}
	if err.Error() != want.Error() {
		t.Fatalf("error = %v, want the lookup's own %v", err, want)
	}
	if got := c.called(); len(got) != 0 {
		t.Fatalf("completer called %v after the pending store failed", got)
	}
}

// (f) An account that already has a binding never runs the completion,
// whether the binding admits the certificate or not.
func TestPendingAdminCompleter_BoundAccountNeverCompletes(t *testing.T) {
	t.Run("bound to the presented certificate", func(t *testing.T) {
		svc := newRealUserStore(t)
		store := newPendingStore(t)
		admin := mintCert(t, "alice", "acme", nil, "")
		pendingFor(t, store, "acme", "alice", admin)
		enroll(t, svc, createUser(t, svc, "acme", "alice", []string{"admin"}).ID, admin)
		c := &recordingCompleter{}

		if _, _, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(admin)); err != nil {
			t.Fatalf("bound admin refused: %v", err)
		}
		if got := c.called(); len(got) != 0 {
			t.Fatalf("completer called %v for an account that has a binding", got)
		}
	})
	t.Run("bound to another certificate", func(t *testing.T) {
		svc := newRealUserStore(t)
		store := newPendingStore(t)
		admin := mintCert(t, "alice", "acme", nil, "")
		pendingFor(t, store, "acme", "alice", admin)
		enroll(t, svc, createUser(t, svc, "acme", "alice", []string{"admin"}).ID, mintCert(t, "alice", "acme", nil, ""))
		c := &recordingCompleter{}

		if _, _, err := completerMiddleware(svc, store, c).authenticate(mtlsContext(admin)); err == nil {
			t.Fatal("a certificate the account is not bound to was admitted")
		}
		if got := c.called(); len(got) != 0 {
			t.Fatalf("completer called %v for an account that has a binding", got)
		}
	})
}

// levelRecorder is a slog.Handler that keeps the level of every record.
type levelRecorder struct {
	mu     sync.Mutex
	levels []slog.Level
}

func (h *levelRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *levelRecorder) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.levels = append(h.levels, r.Level)
	h.mu.Unlock()
	return nil
}
func (h *levelRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *levelRecorder) WithGroup(string) slog.Handler      { return h }

// A node that does not lead the tenant's home group defers the completion
// (tenant.ErrTenantAdminPending): that is logged at Debug, any other failure
// at Warn.
func TestPendingAdminCompleter_DeferralLogsAtDebug(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want slog.Level
	}{
		"deferred":   {err: tenant.ErrTenantAdminPending, want: slog.LevelDebug},
		"real error": {err: errors.New("disk full"), want: slog.LevelWarn},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &levelRecorder{}
			prev := slog.Default()
			slog.SetDefault(slog.New(rec))
			t.Cleanup(func() { slog.SetDefault(prev) })

			store := newPendingStore(t)
			admin := mintCert(t, "alice", "acme", nil, "")
			pendingFor(t, store, "acme", "alice", admin)
			m := completerMiddleware(newRealUserStore(t), store, &recordingCompleter{err: tc.err})
			_ = m.completePendingAdmin(mtlsContext(admin), "acme", nil, &user.UserNotFoundError{})
			rec.mu.Lock()
			defer rec.mu.Unlock()
			if len(rec.levels) != 1 || rec.levels[0] != tc.want {
				t.Fatalf("log levels = %v, want [%v]", rec.levels, tc.want)
			}
		})
	}
}
