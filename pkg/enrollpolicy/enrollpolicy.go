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
// (SPEC row iam-ek-required, #2165).
//
// The one setting today is enrollment.ek_required: whether device enrollment
// and endorsement in the layers above go-qrdb (go-xkms enroll-01 and
// endorse-01; go-quicbaas re-exports it) need a TPM endorsement key. It is
// true until a tenant admin sets it false. go-qrdb stores and serves the
// setting and checks no EK itself: TPM code is go-xkms's.
//
// The setting is a tenant IAM record. It lives in the KVStore the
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
// audits each change: a change its audit trail cannot record is refused.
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
	// SettingEKRequired is the setting's public name.
	SettingEKRequired = "enrollment.ek_required"

	// DefaultEKRequired is the value of a tenant that never set it.
	DefaultEKRequired = true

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
	// the same tenant's setting committed.
	maxSetAttempts = 8

	// settleTimeout bounds the outcome record of a change, which is written
	// even when the caller has gone.
	settleTimeout = 5 * time.Second
)

// ErrInvalidTenantID is returned for an empty tenant id.
var ErrInvalidTenantID = errors.New("enrollpolicy: tenant id is required")

// ErrNoSetting is a transport's refusal of a change that names no setting.
var ErrNoSetting = errors.New("enrollpolicy: name a setting to change: ek_required")

var errNoEKRequired = errors.New("record has no ek_required")

// EnrollmentContendedError refuses a change that lost to another writer of
// the tenant's record on every attempt. Nothing was written: the caller may
// send the change again.
type EnrollmentContendedError struct {
	TenantID string
}

func (e *EnrollmentContendedError) Error() string {
	return fmt.Sprintf("enrollpolicy: enrollment settings of tenant %q were changed by another writer during every attempt; send the change again", e.TenantID)
}

// Setting is a tenant's enrollment setting as read back.
type Setting struct {
	// TenantID is the tenant the setting belongs to.
	TenantID string `json:"tenant_id"`
	// EKRequired is enrollment.ek_required: the stored value, or
	// DefaultEKRequired when the tenant never set it.
	EKRequired bool `json:"ek_required"`
	// Set reports whether the tenant stored a value (false: the default).
	Set bool `json:"ek_required_set"`
	// UpdatedAt and UpdatedBy describe the last change; zero when unset.
	UpdatedAt time.Time `json:"updated_at,omitzero"`
	UpdatedBy string    `json:"updated_by,omitempty"`
}

// record is the stored form. EKRequired is a pointer so that a record without
// it is an unreadable record, not an opt-out nobody made.
type record struct {
	EKRequired *bool     `json:"ek_required"`
	UpdatedAt  time.Time `json:"updated_at"`
	UpdatedBy  string    `json:"updated_by,omitempty"`
}

// TenantLookup is the part of the tenant service this package needs: it
// refuses a tenant that does not exist (tenant.ErrTenantNotFound).
type TenantLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// Error is an enrollment-setting failure: the operation, the tenant and the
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
}

// Option configures a Service.
type Option func(*Service)

// WithAuditLogger records each change in the audit trail. A nil logger
// records nothing.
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
// lookup; neither may be nil.
func NewService(resolver tenant.StoreResolver, tenants TenantLookup, opts ...Option) (*Service, error) {
	if resolver == nil {
		return nil, errors.New("enrollpolicy: store resolver must not be nil")
	}
	if tenants == nil {
		return nil, errors.New("enrollpolicy: tenant lookup must not be nil")
	}
	s := &Service{resolver: resolver, tenants: tenants, now: time.Now}
	for _, o := range opts {
		o(s)
	}
	return s, nil
}

func key(tenantID string) string { return keyPrefix + tenantID }

// Get returns the tenant's setting. A tenant that never set it reads
// DefaultEKRequired with Set false. An unknown tenant, a sealed tenant, an
// unreadable store and an unreadable record are errors: Get never answers a
// value it could not read.
func (s *Service) Get(ctx context.Context, tenantID string) (Setting, error) {
	kv, err := s.storeFor(ctx, "get", tenantID)
	if err != nil {
		return Setting{}, err
	}
	cur, _, err := read(ctx, kv, "get", tenantID)
	return cur, err
}

// read reads the tenant's record from kv and returns it with its stored
// bytes, nil when there is none; op names the caller's operation in an error.
func read(ctx context.Context, kv kvstore.KVStore, op, tenantID string) (Setting, []byte, error) {
	raw, err := kv.Get(ctx, key(tenantID))
	if err != nil {
		return Setting{}, nil, &Error{Op: op, TenantID: tenantID, Err: fmt.Errorf("read record: %w", err)}
	}
	if raw == nil {
		return Setting{TenantID: tenantID, EKRequired: DefaultEKRequired}, nil, nil
	}
	var rec record
	err = json.Unmarshal(raw, &rec)
	if err == nil && rec.EKRequired == nil {
		err = errNoEKRequired
	}
	if err != nil {
		return Setting{}, nil, &Error{Op: op, TenantID: tenantID, Err: fmt.Errorf("decode record: %w", err)}
	}
	return Setting{TenantID: tenantID, EKRequired: *rec.EKRequired, Set: true, UpdatedAt: rec.UpdatedAt, UpdatedBy: rec.UpdatedBy}, raw, nil
}

// SetEKRequired stores enrollment.ek_required for the tenant and audits the
// change with the previous and new values. It returns the setting as stored.
//
// Each attempt records the change as permitted, commits it over the record it
// read, and records the outcome. It refuses, writing nothing, when the
// current record cannot be read, when the permitted record cannot be written
// (*audit.GateError) and when the store has no conditional write
// (kvstore.ErrAtomicWriteUnsupported). A change that loses to another writer
// is retried on what that writer stored, so a success always names the value
// it replaced; one that loses every attempt is refused with
// *EnrollmentContendedError.
func (s *Service) SetEKRequired(ctx context.Context, tenantID string, required bool) (Setting, error) {
	kv, err := s.storeFor(ctx, "set", tenantID)
	if err != nil {
		return Setting{}, err
	}
	fail := func(err error) (Setting, error) {
		return Setting{}, &Error{Op: "set", TenantID: tenantID, Err: err}
	}
	store, ok := kv.(kvstore.AtomicKVStore)
	if !ok {
		return fail(kvstore.ErrAtomicWriteUnsupported)
	}
	for range maxSetAttempts {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		prev, prevRaw, err := read(ctx, store, "set", tenantID)
		if err != nil {
			return Setting{}, err
		}
		ev := changeEvent(ctx, prev, required)
		next := Setting{TenantID: tenantID, EKRequired: required, Set: true, UpdatedAt: s.now().UTC(), UpdatedBy: ev.Actor}
		raw, err := json.Marshal(record{EKRequired: &required, UpdatedAt: next.UpdatedAt, UpdatedBy: next.UpdatedBy})
		if err != nil {
			return fail(fmt.Errorf("encode record: %w", err))
		}
		ev.Outcome = audit.OutcomePermitted
		if err := audit.EmitGated(ctx, s.audit, auditComponent, audit.FailClosed, ev); err != nil {
			return fail(err)
		}
		written, err := writeOver(ctx, store, key(tenantID), prevRaw, raw)
		s.settle(ctx, ev, written, err)
		if err != nil {
			return fail(fmt.Errorf("write record: %w", err))
		}
		if written {
			return next, nil
		}
	}
	return fail(&EnrollmentContendedError{TenantID: tenantID})
}

// writeOver stores next only while k still holds prev; a nil prev is an
// absent record.
func writeOver(ctx context.Context, store kvstore.AtomicKVStore, k string, prev, next []byte) (bool, error) {
	if prev == nil {
		return store.PutIfAbsent(ctx, k, next)
	}
	return store.CompareAndSwap(ctx, k, prev, next)
}

// changeEvent is the audit event of changing prev to required.
func changeEvent(ctx context.Context, prev Setting, required bool) audit.AuditEvent {
	var actor, actorTenant string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor, actorTenant = id.Subject, id.TenantID
	}
	return audit.AuditEvent{
		Actor:    actor,
		TenantID: prev.TenantID,
		Resource: AuditResource,
		Action:   AuditActionSet,
		Attributes: map[string]any{
			"setting":      SettingEKRequired,
			"previous":     prev.EKRequired,
			"previous_set": prev.Set,
			"value":        required,
			"actor_tenant": actorTenant,
		},
	}
}

// settle records the outcome of a permitted change. The write is decided by
// then, so a record that fails is logged and counted, not returned.
func (s *Service) settle(ctx context.Context, ev audit.AuditEvent, written bool, err error) {
	switch {
	case errors.Is(err, kvstore.ErrNotApplied):
		ev.Outcome = audit.OutcomeFailure + ":not-written"
	case err != nil:
		// The store cannot say whether the write committed.
		ev.Outcome = audit.OutcomeFailure + ":outcome-unknown"
	case !written:
		ev.Outcome = audit.OutcomeFailure + ":superseded"
	default:
		ev.Outcome = audit.OutcomeSuccess
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	audit.EmitBestEffort(sctx, s.audit, auditComponent, ev)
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
