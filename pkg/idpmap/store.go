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

package idpmap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	keyPrefixPrimary  = "__sys:idp_mappings/id/"
	keyPrefixProvider = "__sys:idp_mapping_idx/provider/"
	keyPrefixUnique   = "__sys:idp_mapping_idx/key/"

	// defaultReconcileInterval and defaultReconcileWindow bound how long a
	// create whose response was lost waits to see its own write.
	defaultReconcileInterval = 10 * time.Millisecond
	defaultReconcileWindow   = 2 * time.Second

	// undoTimeout bounds the removal of a mapping a create must not leave.
	undoTimeout = 10 * time.Second
)

// Option configures a mapping store.
type Option func(*kvMappingStore)

// WithRoleLookup sets the role resolver CreateMapping checks the role
// against. Without it the store refuses every create.
func WithRoleLookup(roles RoleLookup) Option {
	return func(s *kvMappingStore) { s.roles = roles }
}

// kvMappingStore implements MappingServicer over the store of ONE tenant:
// its keys carry no tenant ID.
//
//	__sys:idp_mappings/id/{id}                        -> Mapping JSON
//	__sys:idp_mapping_idx/provider/{provider}/{id}    -> the same Mapping JSON
//	__sys:idp_mapping_idx/key/{digest}                -> id
//
// The provider index holds the record itself, so that reading a provider's
// mappings is one scan. The copies cannot differ: a mapping is never changed,
// and its keys are written and deleted in one atomic batch.
type kvMappingStore struct {
	store kvstore.MultiGuardedBatchKVStore
	kv    kvstore.KVStore
	roles RoleLookup        // nil refuses every create
	audit audit.AuditLogger // nil disables audit emission

	reconcileInterval time.Duration
	reconcileWindow   time.Duration
}

// NewStore returns a MappingServicer over the store of one tenant. The store
// must apply a guarded batch atomically (ErrStoreNotAtomic otherwise).
func NewStore(store kvstore.KVStore, opts ...Option) (MappingServicer, error) {
	s, err := newMappingStore(store, opts...)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func newMappingStore(store kvstore.KVStore, opts ...Option) (*kvMappingStore, error) {
	if store == nil {
		return nil, &StoreError{Op: "new", Detail: "kvstore must not be nil"}
	}
	guarded, ok := store.(kvstore.MultiGuardedBatchKVStore)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return nil, ErrStoreNotAtomic
	}
	s := &kvMappingStore{
		store:             guarded,
		kv:                store,
		reconcileInterval: defaultReconcileInterval,
		reconcileWindow:   defaultReconcileWindow,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// CreateMapping validates the request, writes the mapping with its index keys
// in one batch, and then reads the role and the provider's count again.
//
// The second read of the role closes the race with role.DeleteRole, which
// marks the role Deleting before its revokers run. Either the mapping was
// written before the mark, and the revoker deletes it, or the mark came first
// and the second read sees it. A role with another CreatedAt is another role
// under the same ID, one this create did not validate.
//
// The second count holds the limit against concurrent creates. Creates that
// compete for the last place can all be refused; they never pass the limit.
func (s *kvMappingStore) CreateMapping(ctx context.Context, req *CreateMappingRequest) (*Mapping, error) {
	if err := validateCreate(req); err != nil {
		return nil, err
	}
	tenantID := tenantid.Normalize(req.TenantID)
	r, err := s.liveRole(ctx, tenantID, req.RoleID)
	if err != nil {
		return nil, err
	}
	if req.Prefix && exactOnly(r) {
		return nil, &ValidationError{Field: "prefix", Reason: fmt.Sprintf("role %q can be mapped by exact value only", r.Name)}
	}
	count, err := s.countProvider(ctx, req.Provider)
	if err != nil {
		return nil, err
	}
	limit := &MappingLimitError{TenantID: tenantID, Provider: req.Provider, Limit: MaxMappingsPerProvider}
	if count >= MaxMappingsPerProvider {
		return nil, limit
	}

	now := time.Now().UTC()
	m := &Mapping{
		ID:            uuid.NewString(),
		TenantID:      tenantID,
		Provider:      req.Provider,
		Claim:         req.Claim,
		Value:         req.Value,
		Prefix:        req.Prefix,
		RoleID:        req.RoleID,
		RoleCreatedAt: r.CreatedAt,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if err := s.write(ctx, m); err != nil {
		return nil, err
	}

	again, err := s.liveRole(ctx, tenantID, req.RoleID)
	if err == nil && !again.CreatedAt.Equal(r.CreatedAt) {
		err = &RoleNotInTenantError{RoleID: req.RoleID, TenantID: tenantID}
	}
	if err != nil {
		return nil, s.undo(ctx, m, err)
	}
	count, err = s.countProvider(ctx, req.Provider)
	if err != nil {
		return nil, s.undo(ctx, m, err)
	}
	if count > MaxMappingsPerProvider {
		return nil, s.undo(ctx, m, limit)
	}
	s.emitAudit(ctx, "create", m, nil)
	return m, nil
}

// GetMapping returns the mapping id of the context's tenant.
func (s *kvMappingStore) GetMapping(ctx context.Context, id string) (*Mapping, error) {
	if id == "" {
		return nil, &ValidationError{Field: "id", Reason: "must not be empty"}
	}
	tenantID := tenantid.Normalize(tenant.FromContext(ctx))
	data, err := s.kv.Get(ctx, primaryKey(id))
	if err != nil {
		return nil, &StoreError{Op: "get", Detail: "primary lookup", Err: err}
	}
	if data == nil {
		return nil, &MappingNotFoundError{ID: id, TenantID: tenantID}
	}
	m, err := decode("get", data)
	if err != nil {
		return nil, err
	}
	if m.TenantID != tenantID {
		return nil, &MappingNotFoundError{ID: id, TenantID: tenantID}
	}
	return m, nil
}

// DeleteMapping removes the mapping id of the context's tenant.
func (s *kvMappingStore) DeleteMapping(ctx context.Context, id string) error {
	m, err := s.GetMapping(ctx, id)
	if err != nil {
		return err
	}
	done, err := s.remove(ctx, "delete", m)
	if err != nil {
		return err
	}
	if !done {
		// Another delete removed it after the read.
		return &MappingNotFoundError{ID: id, TenantID: m.TenantID}
	}
	s.emitAudit(ctx, "delete", m, nil)
	return nil
}

// ListMappings returns a page of the tenant's mappings, or of one provider's.
func (s *kvMappingStore) ListMappings(ctx context.Context, req *ListMappingsRequest) (*ListMappingsResponse, error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	prefix := keyPrefixPrimary
	if req.Provider != "" {
		prefix = providerPrefix(req.Provider)
	}
	all, err := s.scan(ctx, "list", prefix, tenantid.Normalize(req.TenantID))
	if err != nil {
		return nil, err
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })

	page := max(req.Page, 1)
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	total := len(all)
	start := total
	if total > 0 && page-1 <= (total-1)/pageSize {
		start = (page - 1) * pageSize
	}
	end := start + min(pageSize, total-start)
	return &ListMappingsResponse{Mappings: all[start:end], Total: total, HasMore: end < total}, nil
}

// liveRole returns the role id when it is a live role of tenantID, and
// *RoleNotInTenantError when it is missing, being deleted or another tenant's.
func (s *kvMappingStore) liveRole(ctx context.Context, tenantID, id string) (*role.Role, error) {
	refused := &RoleNotInTenantError{RoleID: id, TenantID: tenantID}
	if s.roles == nil {
		return nil, refused
	}
	r, err := s.roles.GetRole(tenant.WithTenantID(ctx, tenantID), id)
	var notFound *role.RoleNotFoundError
	if errors.As(err, &notFound) {
		return nil, refused
	}
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "role lookup", Err: err}
	}
	if r == nil || r.TenantID != tenantID || r.Deleting {
		return nil, refused
	}
	return r, nil
}

// countProvider returns the number of mappings the provider has.
func (s *kvMappingStore) countProvider(ctx context.Context, provider string) (int, error) {
	n := 0
	err := s.kv.Scan(ctx, providerPrefix(provider), func(string, []byte) error {
		n++
		return nil
	})
	if err != nil {
		return 0, &StoreError{Op: "create", Detail: "scan provider index", Err: err}
	}
	return n, nil
}

// write stores m and its index keys in one batch, refused when the same
// mapping is stored already.
func (s *kvMappingStore) write(ctx context.Context, m *Mapping) error {
	data, err := json.Marshal(m)
	if err != nil {
		return &StoreError{Op: "create", Detail: "marshal", Err: err}
	}
	guards := []kvstore.Guard{{Key: primaryKey(m.ID)}, {Key: uniqueKey(m)}}
	writes := []kvstore.KV{
		{Key: primaryKey(m.ID), Value: data},
		{Key: providerKey(m), Value: data},
		{Key: uniqueKey(m), Value: []byte(m.ID)},
	}
	applied, err := s.store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		// Any error but ErrNotApplied leaves the outcome unknown: the batch
		// may have committed and only the response been lost.
		failed := &StoreError{Op: "create", Detail: "atomic create", Err: err}
		if errors.Is(err, kvstore.ErrNotApplied) {
			return failed
		}
		if s.committed(ctx, writes) {
			return nil
		}
		return s.undo(ctx, m, failed)
	}
	if !applied {
		return &MappingExistsError{
			TenantID: m.TenantID, Provider: m.Provider, Claim: m.Claim,
			Value: m.Value, Prefix: m.Prefix, RoleID: m.RoleID,
		}
	}
	return nil
}

// committed reports whether every write of a batch becomes visible within the
// reconcile window. It does not run on the caller's deadline, which is often
// the reason the response was lost.
func (s *kvMappingStore) committed(ctx context.Context, writes []kvstore.KV) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileWindow)
	defer cancel()
	ticker := time.NewTicker(s.reconcileInterval)
	defer ticker.Stop()
	for {
		if s.holds(ctx, writes) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

// holds reports whether every write's key holds the bytes of that write.
func (s *kvMappingStore) holds(ctx context.Context, writes []kvstore.KV) bool {
	for _, w := range writes {
		got, err := s.kv.Get(ctx, w.Key)
		if err != nil || !bytes.Equal(got, w.Value) {
			return false
		}
	}
	return true
}

// undo removes the mapping a create wrote and must not leave, and returns
// cause. When the removal fails the caller learns both.
func (s *kvMappingStore) undo(ctx context.Context, m *Mapping, cause error) error {
	uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if _, err := s.remove(uctx, "create", m); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

// remove deletes m and its index keys in one batch and reports whether this
// call deleted them: false means the mapping was gone already.
func (s *kvMappingStore) remove(ctx context.Context, op string, m *Mapping) (bool, error) {
	guards := []kvstore.Guard{{Key: uniqueKey(m), Value: []byte(m.ID)}}
	writes := []kvstore.KV{
		{Key: primaryKey(m.ID), Delete: true},
		{Key: providerKey(m), Delete: true},
		{Key: uniqueKey(m), Delete: true},
	}
	applied, err := s.store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		return false, &StoreError{Op: op, Detail: "atomic delete", Err: err}
	}
	return applied, nil
}

// scan returns the mappings of tenantID stored under prefix.
func (s *kvMappingStore) scan(ctx context.Context, op, prefix, tenantID string) ([]*Mapping, error) {
	out := []*Mapping{}
	err := s.kv.Scan(ctx, prefix, func(_ string, value []byte) error {
		m, err := decode(op, value)
		if err != nil {
			return err
		}
		if m.TenantID == tenantID {
			out = append(out, m)
		}
		return nil
	})
	if err != nil {
		return nil, &StoreError{Op: op, Detail: "scan mappings", Err: err}
	}
	return out, nil
}

func decode(op string, data []byte) (*Mapping, error) {
	var m Mapping
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, &StoreError{Op: op, Detail: "unmarshal", Err: err}
	}
	return &m, nil
}

// exactOnly reports whether r is mapped by exact value only: Security
// Officer, Admin, tenant agent and Owner. Users can often choose part of a
// claim value, a group name for example, and a prefix would match it. System
// role names are reserved in every tenant, so the name decides.
func exactOnly(r *role.Role) bool {
	switch r.Name {
	case role.RoleNameSO, role.RoleNameAdmin, role.RoleNameTenantAgent, role.RoleNameOwner:
		return true
	}
	return false
}

func validateCreate(req *CreateMappingRequest) error {
	if req == nil {
		return &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	for _, f := range []struct {
		name, value string
		limit       int
	}{
		{"provider", req.Provider, maxNameLength},
		{"claim", req.Claim, maxNameLength},
		{"value", req.Value, maxValueLength},
	} {
		if f.value == "" {
			return &ValidationError{Field: f.name, Reason: "must not be empty"}
		}
		if len(f.value) > f.limit {
			return &ValidationError{Field: f.name, Reason: fmt.Sprintf("must not exceed %d bytes", f.limit)}
		}
		// The record is JSON, which would replace an invalid byte and so
		// store another value than the one asked for.
		if !utf8.ValidString(f.value) {
			return &ValidationError{Field: f.name, Reason: "must be valid UTF-8"}
		}
	}
	if req.RoleID == "" {
		return &ValidationError{Field: "role_id", Reason: "must not be empty"}
	}
	return nil
}

func primaryKey(id string) string { return keyPrefixPrimary + id }

// providerPrefix encodes the provider so that none of its bytes can form a
// key separator.
func providerPrefix(provider string) string {
	return keyPrefixProvider + base64.RawURLEncoding.EncodeToString([]byte(provider)) + "/"
}

func providerKey(m *Mapping) string { return providerPrefix(m.Provider) + m.ID }

// uniqueKey is one key per (provider, claim, value, prefix, role). Each field
// is hashed after its length, so no two tuples give the same input.
func uniqueKey(m *Mapping) string {
	var buf []byte
	for _, f := range []string{m.Provider, m.Claim, m.Value, m.RoleID} {
		buf = binary.BigEndian.AppendUint64(buf, uint64(len(f)))
		buf = append(buf, f...)
	}
	if m.Prefix {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	sum := sha256.Sum256(buf)
	return keyPrefixUnique + hex.EncodeToString(sum[:])
}
