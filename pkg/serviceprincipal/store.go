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
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// keyPrefixPrimary holds a record under <tenant>/<id>.
	keyPrefixPrimary = "__sys:service_principals/id/"
	// keyPrefixName holds a record's id under <tenant>/<name>.
	keyPrefixName = "__sys:service_principal_idx/name/"

	defaultPageSize = 50
	maxPageSize     = 1000
	maxNameLength   = 253
	// writeAttempts bounds the re-reads of a write that lost a race.
	writeAttempts = 8
)

// Store is the service principal store. Every operation reads and writes only
// the tenant of ctx.
type Store interface {
	// Create claims the name in the tenant and writes an active record.
	Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error)
	// Get reads a record by identifier.
	Get(ctx context.Context, id string) (*ServicePrincipal, error)
	// GetByName reads the record that holds name.
	GetByName(ctx context.Context, name string) (*ServicePrincipal, error)
	// List reads one page of the tenant's records.
	List(ctx context.Context, req *ListRequest) (*ListResponse, error)
	// Disable sets StateDisabled; on a disabled record it changes nothing.
	Disable(ctx context.Context, id string) (*ServicePrincipal, error)
	// BindCertificate binds a workload certificate to the record. A name and
	// issuer prove at most one principal of the tenant.
	BindCertificate(ctx context.Context, req *BindCertificateRequest) (*ServicePrincipal, error)
	// CreateClientCredential creates a client credential of the record and
	// returns its secret, once.
	CreateClientCredential(ctx context.Context, id string) (*ClientCredential, error)
	// Unbind removes a credential of the record for good.
	Unbind(ctx context.Context, id, credentialID string) (*ServicePrincipal, error)
	// Delete removes the record and its credentials for good and returns
	// what it removed.
	Delete(ctx context.Context, id string) (*ServicePrincipal, error)
}

// Option configures a store.
type Option func(*options)

type options struct {
	gate           func() error
	credentialGate func() error
	secrets        SecretStore
}

// WithFeatureGate refuses a create with active's error until it returns nil:
// a clustered node writes the record only once every member can read it. A nil
// active leaves the store open.
func WithFeatureGate(active func() error) Option {
	return func(o *options) { o.gate = active }
}

// kvStore keeps the records in the store the resolver names for a tenant.
type kvStore struct {
	resolve func(ctx context.Context, tenantID string) (kvstore.KVStore, error)
	options
}

// NewStore keeps every tenant's records in kv, keyed by tenant.
func NewStore(kv kvstore.KVStore, opts ...Option) (Store, error) {
	if kv == nil {
		return nil, &StoreError{Op: "new", Detail: "kvstore must not be nil"}
	}
	if _, ok := kv.(kvstore.AtomicKVStore); !ok {
		return nil, ErrStoreNotAtomic
	}
	return newStore(func(context.Context, string) (kvstore.KVStore, error) { return kv, nil }, opts), nil
}

// NewRoutingStore keeps each tenant's records in the store resolver names for
// it, the one its users and roles are in. A sealed tenant's store refuses.
func NewRoutingStore(resolver tenant.StoreResolver, opts ...Option) (Store, error) {
	if resolver == nil {
		return nil, &StoreError{Op: "new", Detail: "store resolver must not be nil"}
	}
	return newStore(resolver.Resolve, opts), nil
}

func newStore(resolve func(context.Context, string) (kvstore.KVStore, error), opts []Option) *kvStore {
	s := &kvStore{resolve: resolve}
	for _, opt := range opts {
		opt(&s.options)
	}
	return s
}

// open returns the caller's tenant and its store. A requested tenant other
// than the caller's is refused.
func (s *kvStore) open(ctx context.Context, requested, op string) (string, kvstore.AtomicKVStore, error) {
	effective, err := tenant.EffectiveTenant(ctx, requested, op+" service principal")
	if err != nil {
		return "", nil, err
	}
	kv, err := s.resolve(ctx, effective)
	if err != nil {
		return "", nil, &StoreError{Op: op, Detail: "resolve tenant store", Err: err}
	}
	atomicKV, ok := kv.(kvstore.AtomicKVStore)
	if !ok {
		return "", nil, ErrStoreNotAtomic
	}
	return tenantid.Normalize(effective), atomicKV, nil
}

func (s *kvStore) Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error) {
	const op = "create"
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	tenantID, kv, err := s.open(ctx, req.TenantID, op)
	if err != nil {
		return nil, err
	}
	if err := validateName(req.Name); err != nil {
		return nil, err
	}
	if s.gate != nil {
		if err := s.gate(); err != nil {
			return nil, err
		}
	}
	now := time.Now().UTC()
	p := &ServicePrincipal{
		ID:        uuid.NewString(),
		TenantID:  tenantID,
		Kind:      KindService,
		Name:      req.Name,
		State:     StateActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	data, err := encode(p)
	if err != nil {
		return nil, &StoreError{Op: op, Detail: "marshal", Err: err}
	}
	nameKey, idBytes := nameKey(tenantID, p.Name), []byte(p.ID)
	claimed, err := kv.PutIfAbsent(ctx, nameKey, idBytes)
	if err != nil {
		// The claim may have been applied before its answer was lost.
		s.undoCreate(ctx, kv, p, data)
		return nil, &StoreError{Op: op, Detail: "claim name", Err: err}
	}
	if !claimed {
		return nil, &NameTakenError{Name: p.Name, TenantID: tenantID}
	}
	stored, err := kv.PutIfAbsent(ctx, primaryKey(tenantID, p.ID), data)
	if err != nil {
		s.undoCreate(ctx, kv, p, data)
		return nil, &StoreError{Op: op, Detail: "put record", Err: err}
	}
	if !stored {
		// The generated identifier is held: release only this name claim.
		_, _ = kv.CompareAndDelete(context.WithoutCancel(ctx), nameKey, idBytes)
		return nil, &ConflictError{ID: p.ID}
	}
	return p, nil
}

// undoCreate removes what a failed create may have written, matched by value,
// the record before the name that guards it.
func (s *kvStore) undoCreate(ctx context.Context, kv kvstore.AtomicKVStore, p *ServicePrincipal, data []byte) {
	ctx = context.WithoutCancel(ctx)
	if _, err := kv.CompareAndDelete(ctx, primaryKey(p.TenantID, p.ID), data); err != nil {
		return
	}
	_, _ = kv.CompareAndDelete(ctx, nameKey(p.TenantID, p.Name), []byte(p.ID))
}

func (s *kvStore) Get(ctx context.Context, id string) (*ServicePrincipal, error) {
	tenantID, kv, err := s.open(ctx, "", "get")
	if err != nil {
		return nil, err
	}
	p, _, err := read(ctx, kv, tenantID, id, "get")
	return p, err
}

func (s *kvStore) GetByName(ctx context.Context, name string) (*ServicePrincipal, error) {
	const op = "get by name"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	if err := validateName(name); err != nil {
		return nil, err
	}
	id, err := kv.Get(ctx, nameKey(tenantID, name))
	if err != nil {
		return nil, &StoreError{Op: op, Detail: "name lookup", Err: err}
	}
	if id == nil {
		return nil, &NotFoundError{Ref: name}
	}
	p, _, err := read(ctx, kv, tenantID, string(id), op)
	if err != nil {
		return nil, err
	}
	if p.Name != name {
		return nil, &StoreError{Op: op, Detail: "name index names a record of another name"}
	}
	return p, nil
}

func (s *kvStore) List(ctx context.Context, req *ListRequest) (*ListResponse, error) {
	const op = "list"
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	tenantID, kv, err := s.open(ctx, req.TenantID, op)
	if err != nil {
		return nil, err
	}
	all, err := scan(ctx, kv, tenantID, op)
	if err != nil {
		return nil, err
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })
	size := req.PageSize
	if size <= 0 {
		size = defaultPageSize
	}
	size = min(size, maxPageSize)
	total, start := len(all), len(all)
	if page := max(req.Page, 1); page-1 <= total/size {
		start = min((page-1)*size, total)
	}
	end := start + min(size, total-start)
	return &ListResponse{
		ServicePrincipals: append([]*ServicePrincipal{}, all[start:end]...),
		Total:             total,
		HasMore:           end < total,
	}, nil
}

// scan reads the tenant's records.
func scan(ctx context.Context, kv kvstore.KVStore, tenantID, op string) ([]*ServicePrincipal, error) {
	var all []*ServicePrincipal
	err := kv.Scan(ctx, primaryKey(tenantID, ""), func(key string, value []byte) error {
		p, err := decode(value, tenantID, key, op)
		if err != nil {
			return err
		}
		all = append(all, p)
		return nil
	})
	if err != nil {
		return nil, &StoreError{Op: op, Detail: "scan", Err: err}
	}
	return all, nil
}

func (s *kvStore) Disable(ctx context.Context, id string) (*ServicePrincipal, error) {
	const op = "disable"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	for range writeAttempts {
		p, base, err := read(ctx, kv, tenantID, id, op)
		if err != nil {
			return nil, err
		}
		if p.State == StateDisabled {
			return p, nil
		}
		p.State = StateDisabled
		p.UpdatedAt = time.Now().UTC()
		next, err := encode(p)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "marshal", Err: err}
		}
		swapped, err := kv.CompareAndSwap(ctx, primaryKey(tenantID, id), base, next)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "swap record", Err: err}
		}
		if swapped {
			return p, nil
		}
	}
	return nil, &ConflictError{ID: id}
}

func (s *kvStore) Delete(ctx context.Context, id string) (*ServicePrincipal, error) {
	return s.remove(ctx, id, nil)
}

func (s *kvStore) deleteUnbound(ctx context.Context, id string) (*ServicePrincipal, error) {
	return s.remove(ctx, id, func(p *ServicePrincipal) error {
		if len(p.Credentials) > 0 || len(p.pending) > 0 {
			return ErrNoAuditSink
		}
		return nil
	})
}

func (s *kvStore) deleteSettled(ctx context.Context, id string) (*ServicePrincipal, error) {
	return s.remove(ctx, id, func(p *ServicePrincipal) error {
		if len(p.pending) > 0 {
			return &ConflictError{ID: id}
		}
		return nil
	})
}

// remove deletes the record of id. A keep that is not nil decides on the
// record the delete removes: its error is answered and the record stays.
func (s *kvStore) remove(ctx context.Context, id string, keep func(*ServicePrincipal) error) (*ServicePrincipal, error) {
	const op = "delete"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	for range writeAttempts {
		p, base, err := read(ctx, kv, tenantID, id, op)
		if err != nil {
			return nil, err
		}
		if keep != nil {
			if err := keep(p); err != nil {
				return nil, err
			}
		}
		if err := s.revoke(ctx, kv, p, p.Credentials, op); err != nil {
			return nil, err
		}
		// The name goes before the record: an interrupted delete leaves a record a retry
		// finds, and never a name held by no record.
		if _, err := kv.CompareAndDelete(ctx, nameKey(tenantID, p.Name), []byte(p.ID)); err != nil {
			return nil, &StoreError{Op: op, Detail: "release name", Err: err}
		}
		deleted, err := kv.CompareAndDelete(ctx, primaryKey(tenantID, id), base)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "delete record", Err: err}
		}
		if deleted {
			return p, nil
		}
		if keep != nil {
			// The record changed and may stay: it takes its name back.
			if _, err := kv.PutIfAbsent(ctx, nameKey(tenantID, p.Name), []byte(p.ID)); err != nil {
				return nil, &StoreError{Op: op, Detail: "restore name", Err: err}
			}
		}
	}
	return nil, &ConflictError{ID: id}
}

// read returns the tenant's record of id and the bytes it was decoded from.
func read(ctx context.Context, kv kvstore.KVStore, tenantID, id, op string) (*ServicePrincipal, []byte, error) {
	if id == "" {
		return nil, nil, &ValidationError{Field: "id", Reason: "must not be empty"}
	}
	key := primaryKey(tenantID, id)
	data, err := kv.Get(ctx, key)
	if err != nil {
		return nil, nil, &StoreError{Op: op, Detail: "record lookup", Err: err}
	}
	if data == nil {
		return nil, nil, &NotFoundError{Ref: id}
	}
	p, err := decode(data, tenantID, key, op)
	if err != nil {
		return nil, nil, err
	}
	return p, data, nil
}

// decode refuses a value that is not the record its key names.
func decode(data []byte, tenantID, key, op string) (*ServicePrincipal, error) {
	p := new(ServicePrincipal)
	r := storedRecord{ServicePrincipal: p}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, &StoreError{Op: op, Detail: "unmarshal", Err: err}
	}
	p.pending = r.Pending
	if p.TenantID != tenantID || p.Kind != KindService || primaryKey(p.TenantID, p.ID) != key {
		return nil, &StoreError{Op: op, Detail: "record does not match its key"}
	}
	return p, nil
}

// validateName accepts a name a workload certificate can carry: one SPIFFE ID
// path segment.
func validateName(name string) error {
	if name == "" {
		return &ValidationError{Field: "name", Reason: "must not be empty"}
	}
	if len(name) > maxNameLength {
		return &ValidationError{Field: "name", Reason: "must be at most 253 bytes"}
	}
	id := spiffe.ID{TrustDomain: "tenant", Kind: KindService, Name: name}
	if err := id.Validate(); err != nil {
		return &ValidationError{Field: "name", Reason: "must be letters, digits, '.', '_' and '-', and not '.' or '..'"}
	}
	return nil
}

func primaryKey(tenantID, id string) string { return keyPrefixPrimary + tenantID + "/" + id }

func nameKey(tenantID, name string) string { return keyPrefixName + tenantID + "/" + name }
