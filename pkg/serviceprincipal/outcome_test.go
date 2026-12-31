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

package serviceprincipal

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// lossyLog refuses the outcome of a change while down is set, and takes what
// is recorded before the change.
type lossyLog struct {
	recorder
	down bool
}

func (l *lossyLog) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if l.down && ev.Outcome != audit.OutcomePermitted {
		return errDown
	}
	return l.recorder.Emit(ctx, ev)
}

// as is the tenant acme's context of the caller subject.
func as(subject string) context.Context {
	return auth.WithIdentity(in("acme"), &auth.Identity{Subject: subject, TenantID: "acme"})
}

// actions are the actions of events with their actor and credential.
func actions(events []audit.AuditEvent) []string {
	var out []string
	for _, ev := range events {
		c, _ := ev.Attributes["credential_id"].(string)
		out = append(out, strings.TrimSpace(ev.Action+" "+ev.Actor+" "+c))
	}
	return out
}

func requireDone(t *testing.T, log *recorder, want ...string) {
	t.Helper()
	if got := actions(log.done()); !slices.Equal(got, want) {
		t.Fatalf("done = %q, want %q", got, want)
	}
}

// stored returns the bytes of the record of p.
func stored(t *testing.T, kv *faultKV, p *ServicePrincipal) []byte {
	t.Helper()
	data, err := kv.MemoryKVStore.Get(context.Background(), primaryKey(p.TenantID, p.ID))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// credentialChanges makes each change of p's credentials and returns the
// action with the identifier of the credential it changed.
func credentialChanges(p *ServicePrincipal, bound string) map[string]func(Store, context.Context) (string, error) {
	return map[string]func(Store, context.Context) (string, error){
		AuditActionBindCertificate: func(s Store, ctx context.Context) (string, error) {
			got, err := bind(s, ctx, p.ID, issuerB, "v")
			if err != nil {
				return "", err
			}
			return got.certificate(issuerB, "v").ID, nil
		},
		AuditActionCreateClientCredential: func(s Store, ctx context.Context) (string, error) {
			got, err := s.CreateClientCredential(ctx, p.ID)
			if err != nil {
				return "", err
			}
			return got.CredentialID, nil
		},
		AuditActionUnbindCredential: func(s Store, ctx context.Context) (string, error) {
			_, err := s.Unbind(ctx, p.ID, bound)
			return bound, err
		},
	}
}

// TestCredentialOutcomeIsKeptUntilTheLogTakesIt: a change of a credential is
// made with its outcome, and an outcome the audit log did not take is recorded
// before the next change of that principal, or at the first verb after the
// store is opened again, by the caller who made the change.
func TestCredentialOutcomeIsKeptUntilTheLogTakesIt(t *testing.T) {
	for _, action := range []string{AuditActionBindCertificate, AuditActionCreateClientCredential, AuditActionUnbindCredential} {
		for _, reopened := range []bool{false, true} {
			for _, policy := range []audit.FailurePolicy{audit.FailClosed, audit.FailOpen} {
				name := action + " " + policy.String()
				if reopened {
					name += " reopened"
				}
				t.Run(name, func(t *testing.T) {
					kv, _, plain := newBinding(t)
					p := mustCreate(t, plain, as("7"), "a")
					p = mustBind(t, plain, as("7"), p.ID, issuerA, "w")
					log := &lossyLog{}
					s := WithAudit(plain, log, policy)
					if _, err := s.List(as("7"), &ListRequest{}); err != nil {
						t.Fatal(err)
					}
					log.events, log.down = nil, true
					id, err := credentialChanges(p, p.Credentials[0].ID)[action](s, as("7"))
					if err != nil {
						t.Fatal(err)
					}
					requireDone(t, &log.recorder)
					log.down = false
					if reopened {
						s = WithAudit(plain, log, policy)
						if _, err := s.List(as("8"), &ListRequest{}); err != nil {
							t.Fatal(err)
						}
						requireDone(t, &log.recorder, action+" 7 "+id, AuditActionList+" 8")
					} else {
						if _, err := s.Disable(as("8"), p.ID); err != nil {
							t.Fatal(err)
						}
						requireDone(t, &log.recorder, action+" 7 "+id, AuditActionDisable+" 8")
						if first := log.events[0]; first.Outcome != audit.OutcomePermitted || first.Actor != "7" {
							t.Fatalf("first event = %+v", first)
						}
						if ev := log.done()[0]; ev.Attributes["name"] != "a" || ev.Attributes["state"] != string(StateActive) || ev.Resource != "service_principal:"+p.ID || ev.TenantID != "acme" {
							t.Fatalf("outcome = %+v", ev)
						}
					}
					// The record keeps nothing the log took.
					if data := stored(t, kv, p); bytes.Contains(data, []byte("pending")) {
						t.Fatalf("record = %s, want nothing pending", data)
					}
				})
			}
		}
	}
}

// TestOutcomeIsStoredWithItsChange: the write that adds a credential holds its
// outcome, with neither the secret nor its hash.
func TestOutcomeIsStoredWithItsChange(t *testing.T) {
	kv, _, plain := newBinding(t)
	p := mustCreate(t, plain, as("7"), "a")
	log := &lossyLog{down: true}
	made, err := WithAudit(plain, log, audit.FailClosed).CreateClientCredential(as("7"), p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if first := log.events[0]; first.Attributes["credential_id"] != made.CredentialID {
		t.Fatalf("first record = %+v, want it to name %s", first, made.CredentialID)
	}
	got, err := plain.Get(as("7"), p.ID)
	if err != nil || len(got.pending) != 1 {
		t.Fatalf("Get = %+v, %v, want one pending outcome", got, err)
	}
	o := got.pending[0]
	if o.Action != AuditActionCreateClientCredential || o.CredentialID != made.CredentialID || o.Actor != "7" || o.ID == "" || o.At.IsZero() {
		t.Fatalf("pending = %+v", o)
	}
	if data := stored(t, kv, p); bytes.Contains(data, []byte(made.Secret)) {
		t.Fatal("the record holds the secret")
	}
}

// TestChangeWaitsForAnOwedOutcome: under the fail-closed posture no change of
// a principal is made while the log refuses an outcome it owes.
func TestChangeWaitsForAnOwedOutcome(t *testing.T) {
	_, _, plain := newBinding(t)
	p := mustCreate(t, plain, as("7"), "a")
	log := &lossyLog{down: true}
	s := WithAudit(plain, log, audit.FailClosed)
	p = mustBind(t, s, as("7"), p.ID, issuerA, "w")
	before, err := plain.Get(as("7"), p.ID)
	if err != nil {
		t.Fatal(err)
	}
	verbs := changes(s, as("8"), p, p.Credentials[0].ID)
	for _, verb := range []string{"disable", "delete", "bind", "create client", "unbind"} {
		err := verbs[verb]()
		wantAs[*audit.GateError](t, verb, err)
		requireUnchanged(t, plain, as("7"), before)
	}
	// Another principal owes nothing.
	mustCreate(t, s, as("8"), "b")
}

// TestDeleteKeepsAnOutcomeCommittedMeanwhile: a delete is decided on the
// record it removes, so an outcome added while it runs is not lost with it.
func TestDeleteKeepsAnOutcomeCommittedMeanwhile(t *testing.T) {
	kv, _, plain := newBinding(t)
	p := mustCreate(t, plain, as("7"), "a")
	log := &lossyLog{}
	s := WithAudit(plain, log, audit.FailClosed)
	kv.del = func(key string) (bool, error) {
		if strings.HasPrefix(key, keyPrefixPrimary) {
			kv.del, log.down = nil, true
			p = mustBind(t, s, as("7"), p.ID, issuerA, "w")
			log.down = false
		}
		return false, nil
	}
	_, err := s.Delete(as("8"), p.ID)
	wantAs[*ConflictError](t, "Delete", err)
	if got, err := s.GetByName(as("7"), "a"); err != nil || len(got.Credentials) != 1 {
		t.Fatalf("GetByName = %+v, %v, want the record with its binding", got, err)
	}
	if _, err := s.Delete(as("8"), p.ID); err != nil {
		t.Fatal(err)
	}
	requireDone(t, &log.recorder, AuditActionRead+" 7",
		AuditActionBindCertificate+" 7 "+p.Credentials[0].ID, AuditActionDelete+" 8")
}

// TestOwedOutcomeIsRecordedOnce: an outcome the log took and the record still
// holds is not recorded again by a trail that can tell, and one trail that
// fails does not repeat it in the others.
func TestOwedOutcomeIsRecordedOnce(t *testing.T) {
	kv, _, plain := newBinding(t)
	p := mustCreate(t, plain, as("7"), "a")
	ring, other := audit.NewRingBuffer(32), &recorder{err: errDown}
	s := WithAudit(plain, audit.NewAggregateLogger(ring, other), audit.FailOpen)
	// The first swap adds the credential; the second, which clears the
	// outcome, is lost.
	swaps := 0
	kv.swap = func(string) (bool, error) {
		swaps++
		return swaps == 2, errDown
	}
	p = mustBind(t, s, as("7"), p.ID, issuerA, "w")
	other.err = nil
	if swaps != 1 {
		t.Fatalf("%d swaps, want the outcome kept for the failed trail", swaps)
	}
	for range 2 {
		if _, err := s.Disable(as("7"), p.ID); err != nil {
			t.Fatal(err)
		}
	}
	page, err := ring.Query(context.Background(), audit.Filter{TenantID: "acme", Action: AuditActionBindCertificate, Outcome: audit.OutcomeSuccess})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("ring = %+v, %v, want the binding once", page, err)
	}
	if got := other.done(); len(got) == 0 || got[0].Action != AuditActionBindCertificate {
		t.Fatalf("other trail = %q, want the binding", actions(got))
	}
}

// TestUndeliveredOutcomesAreBounded: under fail-open a log that takes nothing
// does not make the record grow without end.
func TestUndeliveredOutcomesAreBounded(t *testing.T) {
	_, _, plain := newBinding(t)
	p := mustCreate(t, plain, as("7"), "a")
	s := WithAudit(plain, &recorder{err: errDown}, audit.FailOpen)
	for range maxPendingOutcomes + 2 {
		bound := mustBind(t, s, as("7"), p.ID, issuerA, "w")
		if _, err := s.Unbind(as("7"), p.ID, bound.Credentials[0].ID); err != nil {
			t.Fatal(err)
		}
	}
	got, err := plain.Get(as("7"), p.ID)
	if err != nil || len(got.pending) == 0 || len(got.pending) > maxPendingOutcomes {
		t.Fatalf("Get = %d pending, %v, want 1 to %d", len(got.pending), err, maxPendingOutcomes)
	}
	// Without a log the outcomes cannot be recorded, so the record stays.
	if _, err := WithAudit(plain, nil, audit.FailOpen).Delete(as("7"), p.ID); !errors.Is(err, ErrNoAuditSink) {
		t.Fatalf("Delete without a log = %v, want ErrNoAuditSink", err)
	}
	if _, err := s.Delete(as("7"), p.ID); err != nil {
		t.Fatalf("Delete under fail-open = %v", err)
	}
}

// TestCredentialChangesOnAnotherStore: a store that cannot keep an outcome
// with its change makes none.
func TestCredentialChangesOnAnotherStore(t *testing.T) {
	_, _, plain := newBinding(t)
	p := mustCreate(t, plain, as("7"), "a")
	p = mustBind(t, plain, as("7"), p.ID, issuerA, "w")
	s := WithAudit(foreignStore{plain}, &recorder{}, audit.FailOpen)
	for action, do := range credentialChanges(p, p.Credentials[0].ID) {
		if _, err := do(s, as("7")); !errors.Is(err, ErrNoAuditSink) {
			t.Errorf("%s = %v, want ErrNoAuditSink", action, err)
		}
	}
	requireUnchanged(t, plain, as("7"), p)
}
