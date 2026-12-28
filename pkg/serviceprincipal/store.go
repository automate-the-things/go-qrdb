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
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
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
	// keyPrefixMarker holds a deleted record's marker under <tenant>/<id>. It
	// is never removed.
	keyPrefixMarker = "__sys:service_principals/deleted/"
	// keyPrefixDeletedName holds, under <tenant>/<name>, the id of the last
	// principal of that name to be deleted.
	keyPrefixDeletedName = "__sys:service_principal_idx/deleted/"
	// keyPrefixOwed holds, under <tenant>/<id>, the audit event of a delete
	// until the trail has it.
	keyPrefixOwed = "__sys:service_principals/unaudited/"

	defaultPageSize = 50
	maxPageSize     = 1000
	maxNameLength   = 253
	// writeAttempts bounds the re-reads of a write that lost a race.
	writeAttempts = 8
	// settleTimeout bounds the read that settles a write of unknown outcome.
	settleTimeout = 5 * time.Second
	// owedLease is how long an owed event is left to the caller that claimed
	// it. It is longer than a delete and its event take.
	owedLease = time.Minute
)

// Store is the service principal store. Every operation reads and writes only
// the tenant of ctx.
type Store interface {
	// Create claims the name in the tenant and writes an active record. Its
	// identifier is one no principal has or had.
	Create(ctx context.Context, req *CreateRequest) (*ServicePrincipal, error)
	// Get reads a record by identifier. A deleted principal's identifier
	// answers with StateDeleted, its name and the time of the delete.
	Get(ctx context.Context, id string) (*ServicePrincipal, error)
	// GetByName reads the record that holds name. A name whose last holder was
	// deleted is a DeletedError.
	GetByName(ctx context.Context, name string) (*ServicePrincipal, error)
	// List reads one page of the tenant's records. It holds no deleted one.
	List(ctx context.Context, req *ListRequest) (*ListResponse, error)
	// Disable sets StateDisabled; on a disabled record it changes nothing.
	Disable(ctx context.Context, id string) (*ServicePrincipal, error)
	// Delete removes the record and its name for good, leaves a marker of it in
	// the same atomic step, and returns what it removed.
	Delete(ctx context.Context, id string) (*ServicePrincipal, error)
}

// Option configures a store.
type Option func(*options)

type options struct {
	gate       func() error
	markerGate func() error
}

// WithFeatureGate refuses a create with active's error until it returns nil:
// a clustered node writes the record only once every member can read it. A nil
// active leaves the store open.
func WithFeatureGate(active func() error) Option {
	return func(o *options) { o.gate = active }
}

// WithMarkerGate refuses a delete with active's error until it returns nil: a
// clustered node writes a marker only once every member honours it. A nil
// active leaves the store open.
func WithMarkerGate(active func() error) Option {
	return func(o *options) { o.markerGate = active }
}

// atomicStore is what the records need of a store: a swap of one record, and
// a batch that writes and removes several keys in one step.
type atomicStore interface {
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

// marker is what is kept of a deleted principal.
type marker struct {
	ID        string    `json:"id"`
	TenantID  string    `json:"tenantId"`
	Name      string    `json:"name"`
	DeletedAt time.Time `json:"deletedAt"`
}

// owedEvent is the audit event of a delete that the trail may not have yet.
type owedEvent struct {
	Event     audit.AuditEvent `json:"event"`
	ClaimedAt time.Time        `json:"claimedAt"`
}

// owed is an owedEvent as this caller claimed it.
type owed struct {
	kv    atomicStore
	key   string
	value []byte
	event audit.AuditEvent
}

// settle removes the event, which the trail has. One that another caller has
// claimed since stays, for that caller to settle.
func (o *owed) settle(ctx context.Context) error {
	_, err := o.kv.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: o.key, Value: o.value}},
		[]kvstore.KV{{Key: o.key, Delete: true}})
	return err
}

// kvStore keeps the records in the store the resolver names for a tenant.
type kvStore struct {
	resolve func(ctx context.Context, tenantID string) (kvstore.KVStore, error)
	// newID generates the part of an identifier after its tenant. It holds no
	// '.', so an identifier names one tenant and no two tenants share one.
	newID func() string
	options
}

// NewStore keeps every tenant's records in kv, keyed by tenant.
func NewStore(kv kvstore.KVStore, opts ...Option) (Store, error) {
	if kv == nil {
		return nil, &StoreError{Op: "new", Detail: "kvstore must not be nil"}
	}
	if _, ok := kv.(atomicStore); !ok {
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
	s := &kvStore{resolve: resolve, newID: uuid.NewString}
	for _, opt := range opts {
		opt(&s.options)
	}
	return s
}

// open returns the caller's tenant and its store. A requested tenant other
// than the caller's is refused.
func (s *kvStore) open(ctx context.Context, requested, op string) (string, atomicStore, error) {
	effective, err := tenant.EffectiveTenant(ctx, requested, op+" service principal")
	if err != nil {
		return "", nil, err
	}
	kv, err := s.resolve(ctx, effective)
	if err != nil {
		return "", nil, &StoreError{Op: op, Detail: "resolve tenant store", Err: err}
	}
	atomicKV, ok := kv.(atomicStore)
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
		TenantID:  tenantID,
		Kind:      KindService,
		Name:      req.Name,
		State:     StateActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	nameKey := nameKey(tenantID, p.Name)
	for range writeAttempts {
		p.ID = tenantID + "." + s.newID()
		data, err := json.Marshal(p)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "marshal", Err: err}
		}
		recordKey := primaryKey(tenantID, p.ID)
		written, err := kv.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: nameKey}, {Key: recordKey}, {Key: markerKey(tenantID, p.ID)}},
			[]kvstore.KV{{Key: nameKey, Value: []byte(p.ID)}, {Key: recordKey, Value: data}})
		if err != nil {
			// The batch may have been applied before its answer was lost. Then
			// a reader may have seen the identifier, so the create stands.
			if _, _, lerr := settled(ctx, kv, tenantID, p.ID, op); lerr == nil {
				return p, nil
			}
			return nil, &StoreError{Op: op, Detail: "put record", Err: err}
		}
		if written {
			return p, nil
		}
		holder, err := kv.Get(ctx, nameKey)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "name lookup", Err: err}
		}
		if holder != nil {
			return nil, &NameTakenError{Name: p.Name, TenantID: tenantID}
		}
		// The name is free, so the identifier is or was another principal's.
	}
	return nil, &ConflictError{ID: p.ID}
}

// settled reads id after a write of unknown outcome: the record, or the marker
// of a deleted one. A caller that gave up does not stop it.
func settled(ctx context.Context, kv atomicStore, tenantID, id, op string) (*ServicePrincipal, *marker, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	p, _, m, err := lookup(ctx, kv, tenantID, id, op)
	return p, m, err
}

func (s *kvStore) Get(ctx context.Context, id string) (*ServicePrincipal, error) {
	tenantID, kv, err := s.open(ctx, "", "get")
	if err != nil {
		return nil, err
	}
	p, _, m, err := lookup(ctx, kv, tenantID, id, "get")
	if err != nil {
		return nil, err
	}
	if m != nil {
		return &ServicePrincipal{
			ID: m.ID, TenantID: m.TenantID, Kind: KindService, Name: m.Name,
			State: StateDeleted, Deleted: true, UpdatedAt: m.DeletedAt,
		}, nil
	}
	return p, nil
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
		last, err := kv.Get(ctx, deletedNameKey(tenantID, name))
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "deleted name lookup", Err: err}
		}
		if last == nil {
			return nil, &NotFoundError{Ref: name}
		}
		return nil, &DeletedError{ID: string(last), Name: name}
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
	var all []*ServicePrincipal
	err = kv.Scan(ctx, primaryKey(tenantID, ""), func(key string, value []byte) error {
		p, derr := decode(value, tenantID, key, op)
		if derr != nil {
			return derr
		}
		all = append(all, p)
		return nil
	})
	if err != nil {
		return nil, &StoreError{Op: op, Detail: "scan", Err: err}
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
		next, err := json.Marshal(p)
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
	p, _, err := s.deleteOwing(ctx, id, nil)
	return p, err
}

// deleteOwing deletes id and, in the same atomic step, keeps the audit event
// that event makes of it. The caller owes the trail the event it returns. A nil
// event keeps none.
func (s *kvStore) deleteOwing(ctx context.Context, id string, event func(*ServicePrincipal) audit.AuditEvent) (*ServicePrincipal, *owed, error) {
	const op = "delete"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, nil, err
	}
	for range writeAttempts {
		p, base, err := read(ctx, kv, tenantID, id, op)
		if err != nil {
			return nil, nil, err
		}
		holder, err := kv.Get(ctx, nameKey(tenantID, p.Name))
		if err != nil {
			return nil, nil, &StoreError{Op: op, Detail: "name lookup", Err: err}
		}
		if s.markerGate != nil {
			if err := s.markerGate(); err != nil {
				return nil, nil, err
			}
		}
		now := time.Now().UTC()
		m, err := json.Marshal(&marker{ID: p.ID, TenantID: tenantID, Name: p.Name, DeletedAt: now})
		if err != nil {
			return nil, nil, &StoreError{Op: op, Detail: "marshal", Err: err}
		}
		writes := []kvstore.KV{
			{Key: primaryKey(tenantID, id), Delete: true},
			{Key: markerKey(tenantID, id), Value: m},
		}
		var debt *owed
		if event != nil {
			ev := event(p)
			ev.Timestamp = now
			value, err := json.Marshal(&owedEvent{Event: ev, ClaimedAt: now})
			if err != nil {
				return nil, nil, &StoreError{Op: op, Detail: "marshal event", Err: err}
			}
			debt = &owed{kv: kv, key: owedKey(tenantID, id), value: value, event: ev}
			writes = append(writes, kvstore.KV{Key: debt.key, Value: value})
		}
		// A name that is not this record's stays with the record that holds it.
		if string(holder) == p.ID {
			writes = append(writes,
				kvstore.KV{Key: nameKey(tenantID, p.Name), Delete: true},
				kvstore.KV{Key: deletedNameKey(tenantID, p.Name), Value: []byte(p.ID)})
		}
		deleted, err := kv.PutAllIfAllUnchanged(ctx, []kvstore.Guard{
			{Key: primaryKey(tenantID, id), Value: base},
			{Key: nameKey(tenantID, p.Name), Value: holder},
		}, writes)
		if err != nil {
			// The batch may have been applied before its answer was lost. The
			// marker tells, and its time tells whose delete it was.
			_, found, serr := settled(ctx, kv, tenantID, id, op)
			if serr != nil || found == nil {
				return nil, nil, &StoreError{Op: op, Detail: "delete record", Err: err}
			}
			if !found.DeletedAt.Equal(now) {
				return nil, nil, &DeletedError{ID: found.ID, Name: found.Name}
			}
			deleted = true
		}
		if deleted {
			return p, debt, nil
		}
	}
	return nil, nil, &ConflictError{ID: id}
}

// overdue claims the caller's tenant's events that their deleter left behind.
// An entry it cannot read stays and is part of the error.
func (s *kvStore) overdue(ctx context.Context) ([]*owed, error) {
	const op = "audit delete"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	var late []*owed
	var errs []error
	err = kv.Scan(ctx, owedKey(tenantID, ""), func(key string, value []byte) error {
		var e owedEvent
		if err := json.Unmarshal(value, &e); err != nil {
			errs = append(errs, &StoreError{Op: op, Detail: "unmarshal event", Err: err})
		} else if now.Sub(e.ClaimedAt) >= owedLease {
			late = append(late, &owed{kv: kv, key: key, value: append([]byte(nil), value...), event: e.Event})
		}
		return nil
	})
	if err != nil {
		return nil, &StoreError{Op: op, Detail: "scan", Err: err}
	}
	var claimed []*owed
	for _, o := range late {
		next, err := json.Marshal(&owedEvent{Event: o.event, ClaimedAt: now})
		if err != nil {
			errs = append(errs, &StoreError{Op: op, Detail: "marshal event", Err: err})
			continue
		}
		swapped, err := kv.CompareAndSwap(ctx, o.key, o.value, next)
		if err != nil {
			errs = append(errs, &StoreError{Op: op, Detail: "claim event", Err: err})
			continue
		}
		if swapped {
			o.value = next
			claimed = append(claimed, o)
		}
	}
	return claimed, errors.Join(errs...)
}

// read returns the tenant's record of id and the bytes it was decoded from. A
// deleted one is a DeletedError.
func read(ctx context.Context, kv kvstore.KVStore, tenantID, id, op string) (*ServicePrincipal, []byte, error) {
	p, data, m, err := lookup(ctx, kv, tenantID, id, op)
	if err == nil && m != nil {
		err = &DeletedError{ID: m.ID, Name: m.Name}
	}
	return p, data, err
}

// lookup returns the tenant's record of id with the bytes it was decoded from,
// or the marker of a deleted one. The record is read first: a delete replaces
// it by the marker in one step, so an identifier in use or used is found.
func lookup(ctx context.Context, kv kvstore.KVStore, tenantID, id, op string) (*ServicePrincipal, []byte, *marker, error) {
	if id == "" {
		return nil, nil, nil, &ValidationError{Field: "id", Reason: "must not be empty"}
	}
	key := primaryKey(tenantID, id)
	data, err := kv.Get(ctx, key)
	if err != nil {
		return nil, nil, nil, &StoreError{Op: op, Detail: "record lookup", Err: err}
	}
	if data != nil {
		p, err := decode(data, tenantID, key, op)
		if err != nil {
			return nil, nil, nil, err
		}
		return p, data, nil, nil
	}
	data, err = kv.Get(ctx, markerKey(tenantID, id))
	if err != nil {
		return nil, nil, nil, &StoreError{Op: op, Detail: "marker lookup", Err: err}
	}
	if data == nil {
		return nil, nil, nil, &NotFoundError{Ref: id}
	}
	var m marker
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, nil, nil, &StoreError{Op: op, Detail: "unmarshal marker", Err: err}
	}
	if m.TenantID != tenantID || m.ID != id {
		return nil, nil, nil, &StoreError{Op: op, Detail: "marker does not match its key"}
	}
	return nil, nil, &m, nil
}

// decode refuses a value that is not the record its key names.
func decode(data []byte, tenantID, key, op string) (*ServicePrincipal, error) {
	var p ServicePrincipal
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, &StoreError{Op: op, Detail: "unmarshal", Err: err}
	}
	if p.TenantID != tenantID || p.Kind != KindService || primaryKey(p.TenantID, p.ID) != key {
		return nil, &StoreError{Op: op, Detail: "record does not match its key"}
	}
	return &p, nil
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

func markerKey(tenantID, id string) string { return keyPrefixMarker + tenantID + "/" + id }

func owedKey(tenantID, id string) string { return keyPrefixOwed + tenantID + "/" + id }

func deletedNameKey(tenantID, name string) string {
	return keyPrefixDeletedName + tenantID + "/" + name
}
