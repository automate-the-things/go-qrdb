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

package holds

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

const (
	// ActionPlace is the audited action of placing a hold.
	ActionPlace = "hold.place"
	// ActionLift is the audited action of lifting one.
	ActionLift = "hold.lift"
)

// auditResource is the resource of a hold's audit records.
const auditResource = "hold"

// auditComponent labels a hold's audit record that could not be written, on
// the audit write-failure counters.
const auditComponent = "holds"

// auditSettleTimeout bounds the write of an outcome record, which is made
// after the store answered and so does not ride on the request's budget.
const auditSettleTimeout = 5 * time.Second

// Service places and lifts holds. It asks the registry whether the hold may
// exist and whether the caller may act as its source before it reads or
// writes anything, and it audits each call it lets through. There is no call
// that lifts another source's hold, or every hold on a target.
type Service struct {
	registry *Registry
	store    *Store
	audit    audit.AuditLogger
	policy   audit.FailurePolicy
}

// NewService returns the service over registry and store. It records to
// logger under policy: with audit.FailClosed, a call whose record cannot be
// written is refused and changes nothing. A nil logger records nothing.
func NewService(registry *Registry, store *Store, logger audit.AuditLogger, policy audit.FailurePolicy) (*Service, error) {
	if registry == nil {
		return nil, &RegistryRequiredError{}
	}
	if store == nil {
		return nil, &StoreRequiredError{}
	}
	return &Service{registry: registry, store: store, audit: logger, policy: policy}, nil
}

// Place holds id's target for id's source, for reason, one of those the source
// registered. The reference is text of the source's own, such as a ticket, or
// empty. The record names the identity on ctx and its tenant as who asked, and
// the present time. It reports whether it placed the hold: one that stands
// already is a success that changes nothing, and keeps its own reason,
// reference, requester and time. The standing record is not read, so one that
// no longer decodes stands too, until its source lifts it.
//
// It refuses an unregistered kind or source, and a reason the source did not
// register (*UnregisteredError), a caller that may not act as the source
// (*NotSourceError), an empty or malformed field, an identity without a tenant
// or a reference over 1024 bytes (*InvalidFieldError) and, under
// audit.FailClosed, a call that cannot be audited (*audit.GateError); a
// refusal writes no hold. After a *StoreError it is not known whether the hold
// stands: placing it again is safe.
func (s *Service) Place(ctx context.Context, id ID, reason Reason, reference string) (bool, error) {
	caller, err := s.authorize(ctx, id)
	if err != nil {
		return false, err
	}
	if err := s.registry.checkReason(id.Source, reason); err != nil {
		return false, err
	}
	r := Record{
		ID:                id,
		Reason:            reason,
		Reference:         reference,
		RequestedBy:       caller.Subject,
		RequestedByTenant: caller.TenantID,
		PlacedAt:          time.Now().UTC(),
	}
	if _, _, err := r.Encode(); err != nil {
		return false, err
	}
	return s.audited(ctx, func() audit.AuditEvent {
		ev := holdEvent(ActionPlace, caller, id)
		ev.Attributes["reason"] = string(reason)
		ev.Attributes["reference"] = reference
		return ev
	}, func() (bool, error) { return s.store.PutIfAbsent(ctx, r) })
}

// Lift removes the hold of id's source on id's target, and no other source's.
// It reports whether it lifted one: where none stands, it is a success that
// changes nothing. It refuses what Place refuses, but for the reason and the
// reference, which it does not take, and the caller's tenant, which it only
// audits.
func (s *Service) Lift(ctx context.Context, id ID) (bool, error) {
	caller, err := s.authorize(ctx, id)
	if err != nil {
		return false, err
	}
	if _, err := id.Key(); err != nil {
		return false, err
	}
	return s.audited(ctx, func() audit.AuditEvent {
		return holdEvent(ActionLift, caller, id)
	}, func() (bool, error) { return s.store.Remove(ctx, id) })
}

// authorize returns the identity on ctx once id's kind and source are
// registered and that identity may act as the source. It reads no hold, so a
// refusal says nothing about the holds that stand.
func (s *Service) authorize(ctx context.Context, id ID) (*auth.Identity, error) {
	if err := s.registry.Check(id.Kind, id.Source); err != nil {
		return nil, err
	}
	caller := auth.IdentityFromContext(ctx)
	if err := s.registry.MayAct(ctx, id.Source, caller); err != nil {
		return nil, err
	}
	return caller, nil
}

// audited runs change between its two audit records, as a change of a
// tenant's status is recorded: a permitted record first, which under
// audit.FailClosed refuses the change when it cannot be written, and the
// outcome after, best effort, because the change is made by then. The outcome
// of a call that changed nothing is a success whose "changed" is false:
// whether the hold stood is known only once the store answers.
//
// newEvent builds the event afresh for each record: a sink may keep the first
// one's attributes.
func (s *Service) audited(ctx context.Context, newEvent func() audit.AuditEvent, change func() (bool, error)) (bool, error) {
	permitted := newEvent()
	permitted.Outcome = audit.OutcomePermitted
	if err := audit.EmitGated(ctx, s.audit, auditComponent, s.policy, permitted); err != nil {
		return false, err
	}

	changed, err := change()

	outcome := newEvent()
	if err == nil {
		outcome.Outcome = audit.OutcomeSuccess
		outcome.Attributes["changed"] = changed
	} else {
		outcome.Outcome = audit.OutcomeFailure + ":store-failed"
	}
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), auditSettleTimeout)
	defer cancel()
	audit.EmitBestEffort(actx, s.audit, auditComponent, outcome)
	return changed, err
}

// holdEvent renders the event of action on the hold id names, without an
// outcome. The caller's tenant is an attribute, and the event has no tenant of
// its own: the record is the platform's, whatever the kind of target.
func holdEvent(action string, caller *auth.Identity, id ID) audit.AuditEvent {
	return audit.AuditEvent{
		Actor:    caller.Subject,
		Resource: auditResource,
		Action:   action,
		Attributes: map[string]any{
			"kind":         id.Kind,
			"target":       id.Target,
			"source":       id.Source,
			"actor_tenant": caller.TenantID,
		},
	}
}

// RegistryRequiredError reports a Service built without the registry it asks.
type RegistryRequiredError struct{}

func (e *RegistryRequiredError) Error() string {
	return "holds: the registry is required"
}
