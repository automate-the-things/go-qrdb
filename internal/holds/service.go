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
	"errors"
	"log/slog"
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

// errNoTrail is why a service without an audit logger refuses a change under
// audit.FailClosed.
var errNoTrail = errors.New("the service has no audit trail")

// Service is one member's holds: it places and lifts them, answers which stand
// and hands out their events.
//
// Before a placing or a lifting reads or writes anything, the service asks the
// registry whether the hold may exist and whether the caller may act as its
// source, and it audits each call it lets through. There is no call that lifts
// another source's hold, or every hold on a target.
//
// The questions are answered from this member's own copy of the store, for any
// kind and source, registered or not, and for any caller: the caller of the
// service decides who may ask.
type Service struct {
	registry *Registry
	store    *Store
	view     *View
	feed     *Feed
	audit    audit.AuditLogger
	policy   audit.FailurePolicy
}

// NewService returns the service over registry, store and local, this member's
// own copy of what store writes. It records to logger under policy: with
// audit.FailClosed, a call whose record cannot be written is refused and
// changes nothing, and so is every call when logger is nil. The listeners of
// the service end with life, the member's, whether it was followed or not.
//
// follow starts the service's cache and its events. It makes the service
// follow the holds as this member applies them, until ctx ends: its answers
// are cached (View.Follow) and its listeners get their events. done closes
// once ctx has ended and both have stopped. Call it once. w and onRecovered
// are those of View.Follow. It is not a method of the service, which an
// embedder is handed: the node calls it, not the embedder.
//
// An error of follow says that the answers are not cached: each is then read
// from the local store. The events do not depend on that. A watch for them
// that does not open is tried again until it does, and then raises what
// changed since follow was called.
func NewService(life context.Context, registry *Registry, store *Store, local LocalReader, logger audit.AuditLogger, policy audit.FailurePolicy) (
	s *Service, follow func(ctx context.Context, w WatchPrefixer, onRecovered func(func()) (stop func())) (done <-chan struct{}, err error), err error,
) {
	if registry == nil {
		return nil, nil, &RegistryRequiredError{}
	}
	if store == nil {
		return nil, nil, &StoreRequiredError{}
	}
	view, err := NewView(local)
	if err != nil {
		return nil, nil, err
	}
	// The feed lists this member's own copy too: it raises what this member
	// applies, and must start on one that is cut off from the leader.
	feed, err := newFeed(local.ListStale, nil)
	if err != nil {
		return nil, nil, err
	}
	// The view and the feed each have a watch. A listener that asks about the
	// target of its event must not get the answer from before the change.
	feed.changed = view.drop
	context.AfterFunc(life, feed.endListeners)
	s = &Service{registry: registry, store: store, view: view, feed: feed, audit: logger, policy: policy}
	return s, s.follow, nil
}

// follow is the function NewService returns beside s.
func (s *Service) follow(ctx context.Context, w WatchPrefixer, onRecovered func(func()) (stop func())) (done <-chan struct{}, err error) {
	viewDone, err := s.view.Follow(ctx, w, onRecovered)

	s.feed.watches = w
	stop := onRecovered(s.feed.signalRecovered)
	watcher, feedErr := s.feed.start(ctx)
	if feedErr != nil {
		s.feed.logger.Warn("holds: starting the hold events failed in part; will retry",
			slog.Any("error", feedErr))
	}
	go func() {
		defer stop()
		s.feed.run(ctx, watcher)
	}()

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-s.feed.done
		if viewDone != nil {
			<-viewDone
		}
	}()
	return stopped, err
}

// Registry returns the kinds and sources the service knows. A name registered
// there is known to the service's next call.
func (s *Service) Registry() *Registry { return s.registry }

// IsHeld reports whether at least one hold on the target stands, and the
// source of each, as View.IsHeld does: on an error the target must be taken as
// held.
func (s *Service) IsHeld(ctx context.Context, kind, target string) (held bool, sources []string, err error) {
	return s.view.IsHeld(ctx, kind, target)
}

// ByTarget lists the holds that stand on one target, in key order.
func (s *Service) ByTarget(ctx context.Context, kind, target string) ([]Record, error) {
	return s.view.ByTarget(ctx, kind, target)
}

// BySource lists the holds one source has placed, on every target, in key
// order. It reads the key of every hold, so it is not for a hot path.
func (s *Service) BySource(ctx context.Context, source string) ([]Record, error) {
	return s.view.BySource(ctx, source)
}

// Listen adds a listener, which is handed every hold placed or lifted from now
// on, as this member applies it: IsHeld, asked once it has the event, answers
// from a copy that holds the change. Before the member follows its holds the
// listener waits: it gets the changes applied once it does. Once the member
// stops, it ends, also on a member that never followed its holds.
func (s *Service) Listen() *Listener { return s.feed.Listen() }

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
	if s.audit == nil && s.policy != audit.FailOpen {
		return false, &audit.GateError{Component: auditComponent, Err: errNoTrail}
	}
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
