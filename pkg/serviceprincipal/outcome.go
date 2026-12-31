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
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// maxPendingOutcomes bounds what one record keeps under audit.FailOpen,
	// where a change goes on while the log takes nothing.
	maxPendingOutcomes = 64

	// outcomeKey is the attribute a trail tells a delivered outcome by.
	outcomeKey = "outcome_id"
)

// pendingOutcome is the audit outcome of a change of a principal's
// credentials. The write that makes the change stores it in the record, and it
// is removed once the audit log took it. It holds no secret.
type pendingOutcome struct {
	ID           string    `json:"id"`
	Action       string    `json:"action"`
	CredentialID string    `json:"credentialId"`
	Actor        string    `json:"actor,omitempty"`
	State        State     `json:"state"`
	At           time.Time `json:"at"`
}

// storedRecord is the stored form of a service principal.
type storedRecord struct {
	*ServicePrincipal
	Pending []pendingOutcome `json:"pendingOutcomes,omitempty"`
}

func encode(p *ServicePrincipal) ([]byte, error) {
	return json.Marshal(storedRecord{ServicePrincipal: p, Pending: p.pending})
}

// owe adds the outcome of a change of the credential credentialID to the
// record. A change nothing audits has none.
func (p *ServicePrincipal) owe(o *pendingOutcome, credentialID string) {
	if o == nil {
		return
	}
	owed := *o
	owed.CredentialID, owed.State, owed.At = credentialID, p.State, time.Now().UTC()
	p.pending = append(p.pending, owed)
}

// outcomeStore is a store that keeps the outcome of a change of a credential
// with the change.
type outcomeStore interface {
	bindCertificate(ctx context.Context, req *BindCertificateRequest, o *pendingOutcome) (*ServicePrincipal, error)
	createClientCredential(ctx context.Context, id, credentialID string, o *pendingOutcome) (*ClientCredential, error)
	unbind(ctx context.Context, id, credentialID string, o *pendingOutcome) (*ServicePrincipal, error)
	// deleteSettled deletes a record that holds no outcome and refuses any
	// other with *ConflictError, decided on the record the delete removes.
	deleteSettled(ctx context.Context, id string) (*ServicePrincipal, error)
	// owing returns the tenant's records that hold an outcome.
	owing(ctx context.Context) ([]*ServicePrincipal, error)
	// clearOutcomes removes the outcomes ids from the record of id.
	clearOutcomes(ctx context.Context, id string, ids []string) error
}

func (s *kvStore) owing(ctx context.Context) ([]*ServicePrincipal, error) {
	const op = "pending outcomes"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	all, err := scan(ctx, kv, tenantID, op)
	return slices.DeleteFunc(all, func(p *ServicePrincipal) bool { return len(p.pending) == 0 }), err
}

func (s *kvStore) clearOutcomes(ctx context.Context, id string, ids []string) error {
	const op = "clear outcomes"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return err
	}
	_, err = rewrite(ctx, kv, tenantID, id, op, func(p *ServicePrincipal) error {
		p.pending = slices.DeleteFunc(p.pending, func(o pendingOutcome) bool { return slices.Contains(ids, o.ID) })
		return nil
	})
	return err
}

// outcomeSink records an outcome in each trail of an audit log. A trail that
// can tell holds it once, however often it is given.
type outcomeSink struct {
	audit.AuditLogger
	taken bool
}

func (s *outcomeSink) Emit(ctx context.Context, ev audit.AuditEvent) error {
	var errs []error
	for _, trail := range audit.Destinations(s.AuditLogger) {
		var err error
		if once, ok := trail.(audit.OnceEmitter); ok {
			_, err = once.EmitOnce(ctx, ev, outcomeKey)
		} else {
			err = trail.Emit(ctx, ev)
		}
		errs = append(errs, err)
	}
	err := errors.Join(errs...)
	s.taken = err == nil
	return err
}

// deliver records the outcomes p holds, in their order, and removes from the
// record those the log took. The rest stay for the next delivery, and settled
// is false. Under gate an outcome the log does not take is an error where the
// failure policy refuses; where it does not, a full record lets go of it.
func (a *audited) deliver(ctx context.Context, p *ServicePrincipal, gate bool) (settled bool, err error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	owed := p.pending
	p.pending = nil
	sink := &outcomeSink{AuditLogger: a.logger}
	letGo := gate && a.policy == audit.FailOpen && len(owed) >= maxPendingOutcomes
	var done []string
	for _, o := range owed {
		ev := o.event(p)
		if gate {
			err = audit.EmitGated(ctx, sink, auditComponent, a.policy, ev)
		} else {
			audit.EmitBestEffort(ctx, sink, auditComponent, ev)
		}
		if !sink.taken && !letGo {
			break
		}
		done = append(done, o.ID)
	}
	if len(done) > 0 {
		// An outcome that stays is given to the log again.
		_ = a.outcomes.clearOutcomes(ctx, p.ID, done)
	}
	return len(done) == len(owed), err
}

// event is the outcome's record on p. A credential the record no longer holds
// is named by its identifier alone.
func (o pendingOutcome) event(p *ServicePrincipal) audit.AuditEvent {
	attrs := map[string]any{
		"name":          p.Name,
		"state":         string(o.State),
		"credential_id": o.CredentialID,
		"changed_at":    o.At.Format(time.RFC3339Nano),
		outcomeKey:      o.ID,
	}
	if c := p.credentialByID(o.CredentialID); c != nil && c.Kind == CredentialCertificate {
		attrs["certificate_name"], attrs["certificate_issuer"] = c.Name, c.Issuer
	}
	return audit.AuditEvent{
		Actor:      o.Actor,
		TenantID:   p.TenantID,
		Resource:   "service_principal:" + p.ID,
		Action:     o.Action,
		Outcome:    audit.OutcomeSuccess,
		Attributes: attrs,
	}
}

// opened delivers what the records of the caller's tenant hold, at the first
// verb in that tenant since the store was opened. A tenant's store can be
// sealed until then. It is done again when the log or the store fails.
func (a *audited) opened(ctx context.Context) {
	if a.logger == nil || a.outcomes == nil {
		return
	}
	tenantID := tenantid.Normalize(tenant.FromContext(ctx))
	if _, done := a.tenants.Load(tenantID); done {
		return
	}
	owing, err := a.outcomes.owing(ctx)
	if err != nil {
		return
	}
	for _, p := range owing {
		if settled, _ := a.deliver(ctx, p, false); !settled {
			return
		}
	}
	a.tenants.Store(tenantID, struct{}{})
}

// settleOwed delivers what the record of id holds, before its next change.
func (a *audited) settleOwed(ctx context.Context, id string) error {
	a.opened(ctx)
	if a.logger == nil || a.outcomes == nil {
		return nil
	}
	p, err := a.Store.Get(ctx, id)
	if err != nil || len(p.pending) == 0 {
		// The change itself answers for a record that cannot be read.
		return nil
	}
	_, err = a.deliver(ctx, p, true)
	return err
}

// changeCredentials records and makes one change of the credentials of the
// principal id. do stores the outcome with the change.
func (a *audited) changeCredentials(ctx context.Context, action, id string, attrs map[string]any, do func(*pendingOutcome) (*ServicePrincipal, error)) (*ServicePrincipal, error) {
	if a.logger == nil || a.outcomes == nil {
		return nil, ErrNoAuditSink
	}
	if err := a.settleOwed(ctx, id); err != nil {
		return nil, err
	}
	settle, err := a.begin(ctx, action, "service_principal:"+id, attrs)
	if err != nil {
		return nil, err
	}
	p, err := do(&pendingOutcome{ID: uuid.NewString(), Action: action, Actor: actor(ctx)})
	if err != nil {
		settle(nil, err)
		return nil, err
	}
	_, _ = a.deliver(ctx, p, false)
	return p, nil
}
