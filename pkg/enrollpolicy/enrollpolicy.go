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
// The record is written with one Put through that store, so in Raft mode it
// is replicated by the tenant's own group and every replica reads the same
// value. A sealed tenant fails closed with the resolver's error.
//
// Authorization is the transport's: reads need tenants:read on the target,
// writes tenants:set_enrollment (self-scoped; tenants:set_enrollment:cross
// for another tenant). This package checks that the tenant exists and
// audits each change.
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
)

// ErrInvalidTenantID is returned for an empty tenant id.
var ErrInvalidTenantID = errors.New("enrollpolicy: tenant id is required")

// Setting is a tenant's enrollment setting as read back.
type Setting struct {
	// TenantID is the tenant the setting belongs to.
	TenantID string `json:"tenant_id"`
	// EKRequired is enrollment.ek_required: the stored value, or
	// DefaultEKRequired when the tenant never set it.
	EKRequired bool `json:"ek_required"`
	// Set reports whether the tenant stored a value (false: the default).
	Set bool `json:"set"`
	// UpdatedAt and UpdatedBy describe the last change; zero when unset.
	UpdatedAt time.Time `json:"updated_at,omitzero"`
	UpdatedBy string    `json:"updated_by,omitempty"`
}

// record is the stored form.
type record struct {
	EKRequired bool      `json:"ek_required"`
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
	return read(ctx, kv, "get", tenantID)
}

// read reads the tenant's record from kv; op names the caller's operation in
// an error.
func read(ctx context.Context, kv kvStore, op, tenantID string) (Setting, error) {
	raw, err := kv.Get(ctx, key(tenantID))
	if err != nil {
		return Setting{}, &Error{Op: op, TenantID: tenantID, Err: fmt.Errorf("read record: %w", err)}
	}
	if raw == nil {
		return Setting{TenantID: tenantID, EKRequired: DefaultEKRequired}, nil
	}
	var rec record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return Setting{}, &Error{Op: op, TenantID: tenantID, Err: fmt.Errorf("decode record: %w", err)}
	}
	return Setting{TenantID: tenantID, EKRequired: rec.EKRequired, Set: true, UpdatedAt: rec.UpdatedAt, UpdatedBy: rec.UpdatedBy}, nil
}

// SetEKRequired stores enrollment.ek_required for the tenant and audits the
// change with the previous and new values. It returns the setting as stored.
// It refuses, writing nothing, when the current record cannot be read.
func (s *Service) SetEKRequired(ctx context.Context, tenantID string, required bool) (Setting, error) {
	kv, err := s.storeFor(ctx, "set", tenantID)
	if err != nil {
		return Setting{}, err
	}
	prev, err := read(ctx, kv, "set", tenantID)
	if err != nil {
		return Setting{}, err
	}
	var actor, actorTenant string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor, actorTenant = id.Subject, id.TenantID
	}
	rec := record{EKRequired: required, UpdatedAt: s.now().UTC(), UpdatedBy: actor}
	raw, err := json.Marshal(rec)
	if err != nil {
		return Setting{}, &Error{Op: "set", TenantID: tenantID, Err: fmt.Errorf("encode record: %w", err)}
	}
	if err := kv.Put(ctx, key(tenantID), raw); err != nil {
		return Setting{}, &Error{Op: "set", TenantID: tenantID, Err: fmt.Errorf("write record: %w", err)}
	}
	audit.EmitBestEffort(ctx, s.audit, auditComponent, audit.AuditEvent{
		Actor:    actor,
		TenantID: tenantID,
		Resource: AuditResource,
		Action:   AuditActionSet,
		Outcome:  audit.OutcomeSuccess,
		Attributes: map[string]any{
			"setting":      SettingEKRequired,
			"previous":     prev.EKRequired,
			"previous_set": prev.Set,
			"value":        required,
			"actor_tenant": actorTenant,
		},
	})
	return Setting{TenantID: tenantID, EKRequired: rec.EKRequired, Set: true, UpdatedAt: rec.UpdatedAt, UpdatedBy: rec.UpdatedBy}, nil
}

// storeFor refuses an empty or unknown tenant and resolves its store.
func (s *Service) storeFor(ctx context.Context, op, tenantID string) (kvStore, error) {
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

// kvStore is the part of kvstore.KVStore this package uses.
type kvStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, value []byte) error
}
