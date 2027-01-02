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

// Package enrollpolicy stores and serves a tenant's enrollment IAM settings
// (SPEC rows iam-ek-required, #2165, and iam-endorsement-enabled, #3295).
//
// enrollment.ek_required says whether device enrollment and endorsement in
// the layers above go-qrdb (go-xkms enroll-01 and endorse-01; go-quicbaas
// re-exports it) need a TPM endorsement key. It is true until a tenant admin
// sets it false. enrollment.endorsement_enabled says whether a device may be
// enrolled by an administrator's endorsement (go-xkms endorse-01). It is
// false until a tenant admin sets it true. go-qrdb stores and serves the
// settings, checks no EK and runs no challenge: that code is go-xkms's.
//
// The settings are one tenant IAM record. It lives in the KVStore the
// tenant.StoreResolver returns for the tenant, beside the tenant's users and
// roles: for a strict (barrier-isolated) tenant that is the tenant's home
// store, so a node outside the tenant's serving set holds no copy of it; for
// a prefix tenant it is the shared store confined to the tenant's keyspace.
// The record is written through that store with one conditional write, on the
// condition that it is still the record the change was decided on, so in Raft
// mode it is replicated by the tenant's own group and every replica reads the
// same value. A sealed tenant fails closed with the resolver's error.
//
// Authorization is the transport's: reads need tenants:read on the target,
// writes tenants:set_enrollment (self-scoped; tenants:set_enrollment:cross
// for another tenant). This package checks that the tenant exists and
// audits each change: a change its audit trail cannot record is refused, and
// so is a change of endorsement_enabled where no audit trail is configured.
package enrollpolicy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	// SettingEKRequired and SettingEndorsementEnabled are the settings'
	// public names.
	SettingEKRequired         = "enrollment.ek_required"
	SettingEndorsementEnabled = "enrollment.endorsement_enabled"

	// DefaultEKRequired and DefaultEndorsementEnabled are the values of a
	// tenant that never set them.
	DefaultEKRequired         = true
	DefaultEndorsementEnabled = false

	// keyPrefix is the record's key prefix in the tenant's store. The tenant
	// segment that follows it is redundant with the store's own tenant
	// confinement, as for role and user records.
	keyPrefix = "__sys:enrollment/"

	// auditComponent names this package in audit-gate metrics.
	auditComponent = "enrollpolicy"

	// AuditResource and AuditActionSet name the audit record of a change.
	AuditResource  = "tenant_enrollment"
	AuditActionSet = "tenant.enrollment.set"

	// maxSetAttempts bounds how many times a change re-reads the record after
	// losing its conditional write. Each lost attempt means another change of
	// the same tenant's settings committed.
	maxSetAttempts = 8

	// settleTimeout bounds the outcome record of a change, which is written
	// even when the caller has gone.
	settleTimeout = 5 * time.Second
)

// ErrInvalidTenantID is returned for an empty tenant id.
var ErrInvalidTenantID = errors.New("enrollpolicy: tenant id is required")

// ErrNoSetting refuses a change that names no setting.
var ErrNoSetting = errors.New("enrollpolicy: name a setting to change: ek_required or endorsement_enabled")

var errNoAuditLogger = errors.New("no audit logger is configured, and a change of endorsement_enabled is never stored unrecorded")

var errNoStoredSetting = errors.New("record has neither ek_required nor endorsement_enabled")

// EnrollmentContendedError refuses a change that lost to another writer of
// the tenant's record on every attempt. Nothing was written: the caller may
// send the change again.
type EnrollmentContendedError struct {
	TenantID string
}

func (e *EnrollmentContendedError) Error() string {
	return fmt.Sprintf("enrollpolicy: enrollment settings of tenant %q were changed by another writer during every attempt; send the change again", e.TenantID)
}

// Setting is a tenant's enrollment settings as read back.
type Setting struct {
	// TenantID is the tenant the settings belong to.
	TenantID string `json:"tenant_id"`
	// EKRequired is enrollment.ek_required: the stored value, or
	// DefaultEKRequired when the tenant never set it.
	EKRequired bool `json:"ek_required"`
	// Set reports whether the tenant stored EKRequired (false: the default).
	Set bool `json:"ek_required_set"`
	// EndorsementEnabled is enrollment.endorsement_enabled: the stored value,
	// or DefaultEndorsementEnabled when the tenant never set it.
	EndorsementEnabled bool `json:"endorsement_enabled"`
	// EndorsementEnabledSet reports whether the tenant stored
	// EndorsementEnabled (false: the default).
	EndorsementEnabledSet bool `json:"endorsement_enabled_set"`
	// UpdatedAt and UpdatedBy describe the last change of either setting;
	// zero when neither is set.
	UpdatedAt time.Time `json:"updated_at,omitzero"`
	UpdatedBy string    `json:"updated_by,omitempty"`
}

// Change names the settings to store. A nil setting is not named: it stays as
// it is, and so does whether the tenant stored it.
type Change struct {
	EKRequired         *bool
	EndorsementEnabled *bool
}

// Empty reports whether the change names no setting.
func (c Change) Empty() bool { return c.EKRequired == nil && c.EndorsementEnabled == nil }

// record is the stored form. The settings are pointers so that one the tenant
// never set is absent and reads as its default; a record with neither is an
// unreadable record, not a tenant that set nothing.
type record struct {
	EKRequired         *bool     `json:"ek_required,omitempty"`
	EndorsementEnabled *bool     `json:"endorsement_enabled,omitempty"`
	UpdatedAt          time.Time `json:"updated_at"`
	UpdatedBy          string    `json:"updated_by,omitempty"`
}

// setting is the record as tenantID's settings, defaults filled in. The zero
// record is a tenant that never set anything.
func (r record) setting(tenantID string) Setting {
	return Setting{
		TenantID:              tenantID,
		EKRequired:            valueOr(r.EKRequired, DefaultEKRequired),
		Set:                   r.EKRequired != nil,
		EndorsementEnabled:    valueOr(r.EndorsementEnabled, DefaultEndorsementEnabled),
		EndorsementEnabledSet: r.EndorsementEnabled != nil,
		UpdatedAt:             r.UpdatedAt,
		UpdatedBy:             r.UpdatedBy,
	}
}

func valueOr(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

// TenantLookup is the part of the tenant service this package needs: it
// refuses a tenant that does not exist (tenant.ErrTenantNotFound).
type TenantLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// Error is an enrollment-settings failure: the operation, the tenant and the
// cause.
type Error struct {
	Op       string
	TenantID string
	Err      error
}

func (e *Error) Error() string {
	return fmt.Sprintf("enrollpolicy: %s tenant %q: %v", e.Op, e.TenantID, e.Err)
}

func (e *Error) Unwrap() error { return e.Err }

// Service reads and sets tenants' enrollment settings.
type Service struct {
	resolver tenant.StoreResolver
	tenants  TenantLookup
	audit    audit.AuditLogger
	now      func() time.Time
	// endorsementActive refuses while a member of the cluster may still drop
	// endorsement_enabled from the record; nil is always active.
	endorsementActive func() error
}

// Option configures a Service.
type Option func(*Service)

// WithAuditLogger records each change in the audit trail. Without one a change
// that names endorsement_enabled is refused, and a change of ek_required alone
// is stored with no record.
func WithAuditLogger(l audit.AuditLogger) Option {
	return func(s *Service) { s.audit = l }
}

// WithClock replaces the clock that stamps UpdatedAt (tests).
func WithClock(now func() time.Time) Option {
	return func(s *Service) {
		if now != nil {
			s.now = now
		}
	}
}

// NewService returns a Service over the tenant store resolver and tenant
// lookup; neither may be nil. A change of endorsement_enabled is refused with
// the error endorsementActive returns, since a cluster member of a release
// that predates the setting drops it from the record it writes; nil is a node
// that is its own whole cluster, which never refuses.
func NewService(resolver tenant.StoreResolver, tenants TenantLookup, endorsementActive func() error, opts ...Option) (*Service, error) {
	if resolver == nil {
		return nil, errors.New("enrollpolicy: store resolver must not be nil")
	}
	if tenants == nil {
		return nil, errors.New("enrollpolicy: tenant lookup must not be nil")
	}
	s := &Service{resolver: resolver, tenants: tenants, endorsementActive: endorsementActive, now: time.Now}
	for _, o := range opts {
		o(s)
	}
	return s, nil
}

func key(tenantID string) string { return keyPrefix + tenantID }

// Get returns the tenant's settings. One the tenant never set reads as its
// default and as not set. An unknown tenant, a sealed tenant, an unreadable
// store and an unreadable record are errors: Get never answers a value it
// could not read.
func (s *Service) Get(ctx context.Context, tenantID string) (Setting, error) {
	kv, err := s.storeFor(ctx, "get", tenantID)
	if err != nil {
		return Setting{}, err
	}
	cur, _, err := read(ctx, kv, "get", tenantID)
	if err != nil {
		return Setting{}, err
	}
	return cur.setting(tenantID), nil
}

// read reads the tenant's record from kv and returns it with its stored
// bytes, nil when there is none; op names the caller's operation in an error.
func read(ctx context.Context, kv kvstore.KVStore, op, tenantID string) (record, []byte, error) {
	raw, err := kv.Get(ctx, key(tenantID))
	if err != nil {
		return record{}, nil, &Error{Op: op, TenantID: tenantID, Err: fmt.Errorf("read record: %w", err)}
	}
	if raw == nil {
		return record{}, nil, nil
	}
	var rec record
	err = json.Unmarshal(raw, &rec)
	if err == nil && rec.EKRequired == nil && rec.EndorsementEnabled == nil {
		err = errNoStoredSetting
	}
	if err != nil {
		return record{}, nil, &Error{Op: op, TenantID: tenantID, Err: fmt.Errorf("decode record: %w", err)}
	}
	return rec, raw, nil
}

// SetEKRequired stores enrollment.ek_required for the tenant, as Set does.
func (s *Service) SetEKRequired(ctx context.Context, tenantID string, required bool) (Setting, error) {
	return s.Set(ctx, tenantID, Change{EKRequired: &required})
}

// Set stores the settings the change names for the tenant, leaves the other
// as it is, and audits each named setting with its previous and new values.
// It returns the settings as stored. A change that names none is refused with
// ErrNoSetting.
//
// Each attempt records the change as permitted, commits it over the record it
// read, and records the outcome. It refuses, writing nothing, when the
// current record cannot be read, when a permitted record cannot be written
// (*audit.GateError) and when the store has no conditional write
// (kvstore.ErrAtomicWriteUnsupported). A change that names endorsement_enabled
// is refused whole until every member of the cluster supports the setting, and
// when no audit logger is configured (*audit.GateError). A change that loses to another writer
// is retried on what that writer stored, so a success always names the value
// it replaced and keeps the setting it does not name; one that loses every
// attempt is refused with *EnrollmentContendedError.
func (s *Service) Set(ctx context.Context, tenantID string, change Change) (Setting, error) {
	if change.Empty() {
		return Setting{}, ErrNoSetting
	}
	kv, err := s.storeFor(ctx, "set", tenantID)
	if err != nil {
		return Setting{}, err
	}
	fail := func(err error) (Setting, error) {
		return Setting{}, &Error{Op: "set", TenantID: tenantID, Err: err}
	}
	if change.EndorsementEnabled != nil {
		if s.endorsementActive != nil {
			if err := s.endorsementActive(); err != nil {
				return fail(err)
			}
		}
		if s.audit == nil {
			return fail(&audit.GateError{Component: auditComponent, Err: errNoAuditLogger})
		}
	}
	store, ok := kv.(kvstore.AtomicKVStore)
	if !ok {
		return fail(kvstore.ErrAtomicWriteUnsupported)
	}
	var actor, actorTenant string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor, actorTenant = id.Subject, id.TenantID
	}
	for range maxSetAttempts {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		prev, prevRaw, err := read(ctx, store, "set", tenantID)
		if err != nil {
			return Setting{}, err
		}
		next := prev.with(change)
		next.UpdatedAt, next.UpdatedBy = s.now().UTC(), actor
		raw, err := json.Marshal(next)
		if err != nil {
			return fail(fmt.Errorf("encode record: %w", err))
		}
		evs := changeEvents(prev.setting(tenantID), change, actor, actorTenant)
		if err := s.permit(ctx, evs); err != nil {
			return fail(err)
		}
		written, err := writeOver(ctx, store, key(tenantID), prevRaw, raw)
		s.settle(ctx, evs, written, err)
		if err != nil {
			return fail(fmt.Errorf("write record: %w", err))
		}
		if written {
			return next.setting(tenantID), nil
		}
	}
	return fail(&EnrollmentContendedError{TenantID: tenantID})
}

// with is the record with the settings the change names stored over it.
func (r record) with(change Change) record {
	if change.EKRequired != nil {
		r.EKRequired = change.EKRequired
	}
	if change.EndorsementEnabled != nil {
		r.EndorsementEnabled = change.EndorsementEnabled
	}
	return r
}

// writeOver stores next only while k still holds prev; a nil prev is an
// absent record.
func writeOver(ctx context.Context, store kvstore.AtomicKVStore, k string, prev, next []byte) (bool, error) {
	if prev == nil {
		return store.PutIfAbsent(ctx, k, next)
	}
	return store.CompareAndSwap(ctx, k, prev, next)
}

// changeEvents are the audit events of applying change to prev: one per
// setting the change names.
func changeEvents(prev Setting, change Change, actor, actorTenant string) []audit.AuditEvent {
	var evs []audit.AuditEvent
	add := func(setting string, previous, previousSet bool, value *bool) {
		if value == nil {
			return
		}
		evs = append(evs, audit.AuditEvent{
			Actor:    actor,
			TenantID: prev.TenantID,
			Resource: AuditResource,
			Action:   AuditActionSet,
			Attributes: map[string]any{
				"setting":      setting,
				"previous":     previous,
				"previous_set": previousSet,
				"value":        *value,
				"actor_tenant": actorTenant,
			},
		})
	}
	add(SettingEKRequired, prev.EKRequired, prev.Set, change.EKRequired)
	add(SettingEndorsementEnabled, prev.EndorsementEnabled, prev.EndorsementEnabledSet, change.EndorsementEnabled)
	return evs
}

// permit records every event as permitted before the write. When one cannot
// be recorded the change is refused, and the events recorded before it are
// settled as not written.
func (s *Service) permit(ctx context.Context, evs []audit.AuditEvent) error {
	for i, ev := range evs {
		ev.Outcome = audit.OutcomePermitted
		if err := audit.EmitGated(ctx, s.audit, auditComponent, audit.FailClosed, ev); err != nil {
			s.settle(ctx, evs[:i], false, kvstore.ErrNotApplied)
			return err
		}
	}
	return nil
}

// settle records the outcome of a permitted change, once per event. The write
// is decided by then, so a record that fails is logged and counted, not
// returned.
func (s *Service) settle(ctx context.Context, evs []audit.AuditEvent, written bool, err error) {
	var outcome string
	switch {
	case errors.Is(err, kvstore.ErrNotApplied):
		outcome = audit.OutcomeFailure + ":not-written"
	case err != nil:
		// The store cannot say whether the write committed.
		outcome = audit.OutcomeFailure + ":outcome-unknown"
	case !written:
		outcome = audit.OutcomeFailure + ":superseded"
	default:
		outcome = audit.OutcomeSuccess
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	for _, ev := range evs {
		ev.Outcome = outcome
		audit.EmitBestEffort(sctx, s.audit, auditComponent, ev)
	}
}

// storeFor refuses an empty or unknown tenant and resolves its store.
func (s *Service) storeFor(ctx context.Context, op, tenantID string) (kvstore.KVStore, error) {
	if strings.TrimSpace(tenantID) == "" {
		return nil, ErrInvalidTenantID
	}
	info, err := s.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, &Error{Op: op, TenantID: tenantID, Err: err}
	}
	if info == nil {
		return nil, &Error{Op: op, TenantID: tenantID, Err: tenant.ErrTenantNotFound}
	}
	kv, err := s.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, &Error{Op: op, TenantID: tenantID, Err: err}
	}
	if kv == nil {
		return nil, &Error{Op: op, TenantID: tenantID, Err: errors.New("store resolver returned no store")}
	}
	return kv, nil
}
