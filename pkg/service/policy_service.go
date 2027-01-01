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

package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/policycreates"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// policyKeyPrefix is the reserved keyspace holding one tenant's ABAC policy
// documents, one record per policy name. The key carries no tenant segment:
// every record is written through the tenant's resolver-served store, which
// confines it to that tenant (docs/multi-tenancy/architecture.md).
const policyKeyPrefix = "__sys:abac_policy/"

// policyCreatesKey counts the policy creates of a tenant that is held to a
// quota, beside its policies and outside their prefix. Each is guarded on the value it
// read before counting the policies and moves it in the batch that writes
// the policy, so of two creates that counted the same policies only one
// commits and the other counts again. A delete leaves it alone: fewer
// policies than were counted never carries a create past the quota.
// Lowering the quota moves it too (pkg/tenant updateTenantQuotas), so a
// create that read the earlier limit loses its batch and reads it again.
const policyCreatesKey = policycreates.Key

// maxPolicyCreateAttempts bounds how many times a create counts again after
// losing its guarded batch to another create. Each lost attempt means some
// other create of the same tenant committed.
const maxPolicyCreateAttempts = 32

// maxPolicyNameLen bounds a policy name, which is also a key segment.
const maxPolicyNameLen = 253

// The page sizes of ListPolicies are those of the tenant listing.
const (
	// DefaultPolicyPageSize is the page size ListPolicies uses for 0.
	DefaultPolicyPageSize = tenant.DefaultDeletedTenantsPageSize

	// MaxPolicyPageSize is the largest page ListPolicies returns.
	MaxPolicyPageSize = tenant.MaxDeletedTenantsPageSize
)

// PolicyPage is one page of a tenant's ABAC policies, in ascending name
// order.
type PolicyPage struct {
	// Policies holds this page's documents; empty, never nil.
	Policies []*abac.Policy

	// NextPageToken resumes the listing after this page. It is empty on the
	// last page. It is opaque: callers pass it back unchanged.
	NextPageToken string

	// Total is the number of policies the tenant held when this page was
	// read, whatever the page.
	Total int64
}

// PolicyServicer manages ABAC policy documents (pkg/auth/abac.Policy) as
// tenant-scoped records stored in qrdb. Every transport's policy endpoints
// delegate to it.
//
// A tenant argument, or a document's metadata.tenant, may be empty, meaning
// the caller's own tenant (tenant.FromContext); any other tenant is refused
// with *PolicyCrossTenantError, the system tenant's caller included.
//
// The service stores the document it is given and returns it unchanged on
// every read: it never normalises the spec. In particular spec.enabled is
// presence-tracked, so a policy written without it reads back with
// PolicySpec.Enabled nil (absent, meaning enabled) and one written with
// false reads back false. The service sets only metadata.tenant (when empty)
// and the metadata.created and metadata.updated timestamps.
type PolicyServicer interface {
	// CreatePolicy validates, compiles and stores a new policy, refusing a
	// name the tenant already holds with *PolicyExistsError and a policy
	// beyond the tenant's max_abac_policies quota with
	// *quota.ExceededError; a refused create writes nothing. It returns the
	// stored document, or *PolicyConflictError when concurrent creates of
	// the tenant kept it from committing.
	CreatePolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error)

	// GetPolicy returns the stored document of one policy, or
	// *PolicyNotFoundError.
	GetPolicy(ctx context.Context, tenantID, name string) (*abac.Policy, error)

	// ListPolicies returns one page of the tenant's policy documents, sorted
	// by name. pageToken is the previous page's NextPageToken, empty for the
	// first page. A pageSize of 0 is DefaultPolicyPageSize and one above
	// MaxPolicyPageSize is served at that maximum. A negative pageSize, or a
	// pageToken that is not one of this tenant's listing, is refused with
	// *tenant.InvalidPageRequestError.
	ListPolicies(ctx context.Context, tenantID, pageToken string, pageSize int) (*PolicyPage, error)

	// UpdatePolicy replaces an existing policy's document as a guarded
	// swap, keeping its creation time. It returns *PolicyNotFoundError when
	// the policy does not exist and *PolicyConflictError when the stored
	// document changed concurrently or, when the document carries a
	// metadata.updated, when the stored version is not that one.
	UpdatePolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error)

	// DeletePolicy removes one policy as a guarded delete. It returns
	// *PolicyNotFoundError when the policy does not exist and
	// *PolicyConflictError when the stored document changed concurrently.
	DeletePolicy(ctx context.Context, tenantID, name string) error
}

// PolicyService implements PolicyServicer over a tenant.StoreResolver, so
// each tenant's policies live in that tenant's own store.
type PolicyService struct {
	resolver tenant.StoreResolver
	limits   quota.QuotaProvider // nil: no quota is enforced
	checker  quota.Checker       // over limits and countPolicies; nil with it
	now      func() time.Time
}

// PolicyServiceOption configures a PolicyService.
type PolicyServiceOption func(*PolicyService)

// WithPolicyQuotas holds every tenant but the system tenant to its
// max_abac_policies quota as limits reports it. A limit that cannot be read
// refuses the create.
func WithPolicyQuotas(limits quota.QuotaProvider) PolicyServiceOption {
	return func(s *PolicyService) { s.limits = limits }
}

var _ PolicyServicer = (*PolicyService)(nil)

// NewPolicyService creates a PolicyService over resolver.
func NewPolicyService(resolver tenant.StoreResolver, opts ...PolicyServiceOption) (*PolicyService, error) {
	if resolver == nil {
		return nil, &SubsystemNotConfiguredError{Subsystem: "abac policy store resolver"}
	}
	s := &PolicyService{resolver: resolver, now: func() time.Time { return time.Now().UTC() }}
	for _, opt := range opts {
		opt(s)
	}
	if s.limits != nil {
		checker, err := quota.NewService(s.limits, nil)
		if err != nil {
			return nil, err
		}
		checker.RegisterCounter(quota.ResourceABACPolicies, s.countPolicies)
		s.checker = checker
	}
	return s, nil
}

// countPolicies is the quota.CountFunc of quota.ResourceABACPolicies: the
// policy records in the tenant's store, by key: no document is read.
func (s *PolicyService) countPolicies(ctx context.Context, tenantID string) (int64, error) {
	store, err := s.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	keys, err := store.List(ctx, policyKeyPrefix)
	return int64(len(keys)), err
}

// CreatePolicy implements PolicyServicer.
func (s *PolicyService) CreatePolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	doc, tenantID, err := s.prepare(ctx, policy)
	if err != nil {
		return nil, err
	}
	commit, err := s.createCommit(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	now := s.now()
	doc.Metadata.Created = now
	doc.Metadata.Updated = now
	data, err := json.Marshal(doc)
	if err != nil {
		return nil, &PolicyInvalidError{Name: doc.Metadata.Name, Reason: "encode", Err: err}
	}
	if err := commit(ctx, doc.Metadata.Name, data); err != nil {
		return nil, err
	}
	return decodePolicy(tenantID, policyKey(doc.Metadata.Name), data)
}

// createCommit returns how a create of tenantID writes its record: counted
// against the quota where one is enforced, and as one guarded write of the
// record alone without a quota provider and for the system tenant, which is
// exempt.
func (s *PolicyService) createCommit(ctx context.Context, tenantID string) (func(ctx context.Context, name string, data []byte) error, error) {
	if s.checker == nil || tenantid.IsSystem(tenantID) {
		store, err := s.atomicStore(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, name string, data []byte) error {
			stored, err := store.PutIfAbsent(ctx, policyKey(name), data)
			if err != nil {
				return err
			}
			if !stored {
				return &PolicyExistsError{Tenant: tenantID, Name: name}
			}
			return nil
		}, nil
	}
	store, err := s.batchStore(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, name string, data []byte) error {
		return s.commitCounted(ctx, store, tenantID, name, data)
	}, nil
}

// commitCounted writes a new policy record and moves policyCreatesKey in one
// batch, guarded on the record's absence and on the create count read before
// the tenant's policies were counted against its quota.
func (s *PolicyService) commitCounted(ctx context.Context, store kvstore.MultiGuardedBatchKVStore, tenantID, name string, data []byte) error {
	key := policyKey(name)
	for range maxPolicyCreateAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		creates, err := store.Get(ctx, policyCreatesKey)
		if err != nil {
			return err
		}
		next, err := nextPolicyCreates(tenantID, creates)
		if err != nil {
			return err
		}
		held, err := store.Get(ctx, key)
		if err != nil {
			return err
		}
		if held != nil {
			return &PolicyExistsError{Tenant: tenantID, Name: name}
		}
		if err := s.checker.Check(ctx, tenantID, quota.ResourceABACPolicies); err != nil {
			return err
		}
		stored, err := store.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: key}, {Key: policyCreatesKey, Value: creates}},
			[]kvstore.KV{{Key: key, Value: data}, {Key: policyCreatesKey, Value: next}})
		if err != nil {
			return err
		}
		if stored {
			return nil
		}
	}
	return &PolicyConflictError{Tenant: tenantID, Name: name}
}

// nextPolicyCreates returns the create count after current, the stored one
// (nil before the tenant's first counted create).
func nextPolicyCreates(tenantID string, current []byte) ([]byte, error) {
	next, err := policycreates.Next(current)
	if err != nil {
		return nil, &PolicyCorruptError{Tenant: tenantID, Key: policyCreatesKey, Err: err}
	}
	return next, nil
}

// GetPolicy implements PolicyServicer.
func (s *PolicyService) GetPolicy(ctx context.Context, tenantID, name string) (*abac.Policy, error) {
	target, err := policyTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if err := validatePolicyName(name); err != nil {
		return nil, err
	}
	store, err := s.resolver.Resolve(ctx, target)
	if err != nil {
		return nil, err
	}
	data, err := store.Get(ctx, policyKey(name))
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, &PolicyNotFoundError{Tenant: target, Name: name}
	}
	return decodePolicy(target, policyKey(name), data)
}

// policyRecord is one stored policy, not yet decoded.
type policyRecord struct {
	key   string
	value []byte
}

// ListPolicies implements PolicyServicer. One scan of the tenant's policies
// counts them all and keeps only the records of the page, plus one that
// tells whether another page follows.
func (s *PolicyService) ListPolicies(ctx context.Context, tenantID, pageToken string, pageSize int) (*PolicyPage, error) {
	target, err := policyTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	size, err := policyPageSize(pageSize)
	if err != nil {
		return nil, err
	}
	after, err := decodePolicyPageToken(target, pageToken)
	if err != nil {
		return nil, err
	}
	store, err := s.resolver.Resolve(ctx, target)
	if err != nil {
		return nil, err
	}
	page := &PolicyPage{}
	var records []policyRecord
	err = store.Scan(ctx, policyKeyPrefix, func(key string, value []byte) error {
		page.Total++
		if after != "" && key <= policyKey(after) {
			return nil
		}
		// Not every store scans in key order, so each record is placed.
		at, _ := slices.BinarySearchFunc(records, key, func(r policyRecord, k string) int { return strings.Compare(r.key, k) })
		if at > size {
			return nil
		}
		records = slices.Insert(records, at, policyRecord{key: key, value: bytes.Clone(value)})
		records = records[:min(len(records), size+1)]
		return nil
	})
	if err != nil {
		return nil, err
	}
	more := len(records) > size
	records = records[:min(len(records), size)]
	page.Policies = make([]*abac.Policy, 0, len(records))
	for _, r := range records {
		p, err := decodePolicy(target, r.key, r.value)
		if err != nil {
			return nil, err
		}
		page.Policies = append(page.Policies, p)
	}
	if more {
		page.NextPageToken = encodePolicyPageToken(target, page.Policies[size-1].Metadata.Name)
	}
	return page, nil
}

// policyPageSize resolves a requested page size: negative is refused, 0 is
// the default, and anything above the maximum is served at the maximum.
func policyPageSize(size int) (int, error) {
	if size < 0 {
		return 0, &tenant.InvalidPageRequestError{Field: "page_size", Reason: "must not be negative"}
	}
	if size == 0 {
		return DefaultPolicyPageSize, nil
	}
	return min(size, MaxPolicyPageSize), nil
}

// encodePolicyPageToken returns the token that resumes tenantID's listing
// after the policy named last. It names the tenant, so that a token taken
// from another tenant's listing is refused rather than read as a position
// in this one. A policy name holds no '/', so the last one ends the tenant.
func encodePolicyPageToken(tenantID, last string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(tenantID + "/" + last))
}

// decodePolicyPageToken returns the policy name a token resumes after, and
// "" for the empty token of the first page.
func decodePolicyPageToken(tenantID, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	at := strings.LastIndexByte(string(raw), '/')
	if err != nil || at < 0 || string(raw[:at]) != tenantID || validatePolicyName(string(raw[at+1:])) != nil {
		return "", &tenant.InvalidPageRequestError{Field: "page_token", Reason: "not a valid page token for this listing"}
	}
	return string(raw[at+1:]), nil
}

// UpdatePolicy implements PolicyServicer.
func (s *PolicyService) UpdatePolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	doc, tenantID, err := s.prepare(ctx, policy)
	if err != nil {
		return nil, err
	}
	store, err := s.atomicStore(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	key := policyKey(doc.Metadata.Name)
	current, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if current == nil {
		return nil, &PolicyNotFoundError{Tenant: tenantID, Name: doc.Metadata.Name}
	}
	existing, err := decodePolicy(tenantID, key, current)
	if err != nil {
		return nil, err
	}
	// metadata.updated is the version the caller read: a document that
	// carries one replaces only that version, so an edit made since is never
	// overwritten with the caller's older copy. A document without one (a
	// hand-written file) replaces whatever is stored.
	if !policy.Metadata.Updated.IsZero() && !policy.Metadata.Updated.Equal(existing.Metadata.Updated) {
		return nil, &PolicyConflictError{Tenant: tenantID, Name: doc.Metadata.Name}
	}
	doc.Metadata.Created = existing.Metadata.Created
	// Each write moves the version forward, even on a clock that has not.
	doc.Metadata.Updated = s.now()
	if !doc.Metadata.Updated.After(existing.Metadata.Updated) {
		doc.Metadata.Updated = existing.Metadata.Updated.Add(time.Nanosecond)
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return nil, &PolicyInvalidError{Name: doc.Metadata.Name, Reason: "encode", Err: err}
	}
	swapped, err := store.CompareAndSwap(ctx, key, current, data)
	if err != nil {
		return nil, err
	}
	if !swapped {
		return nil, &PolicyConflictError{Tenant: tenantID, Name: doc.Metadata.Name}
	}
	return decodePolicy(tenantID, key, data)
}

// DeletePolicy implements PolicyServicer.
func (s *PolicyService) DeletePolicy(ctx context.Context, tenantID, name string) error {
	target, err := policyTenant(ctx, tenantID)
	if err != nil {
		return err
	}
	if err := validatePolicyName(name); err != nil {
		return err
	}
	store, err := s.atomicStore(ctx, target)
	if err != nil {
		return err
	}
	key := policyKey(name)
	current, err := store.Get(ctx, key)
	if err != nil {
		return err
	}
	if current == nil {
		return &PolicyNotFoundError{Tenant: target, Name: name}
	}
	deleted, err := store.CompareAndDelete(ctx, key, current)
	if err != nil {
		return err
	}
	if !deleted {
		return &PolicyConflictError{Tenant: target, Name: name}
	}
	return nil
}

// prepare resolves the document's tenant, fills an empty metadata.tenant
// with it, and validates and compiles the document. It returns a copy: the
// caller's policy is never modified.
func (s *PolicyService) prepare(ctx context.Context, policy *abac.Policy) (*abac.Policy, string, error) {
	if policy == nil {
		return nil, "", ErrNilRequest
	}
	tenantID, err := policyTenant(ctx, policy.Metadata.Tenant)
	if err != nil {
		return nil, "", err
	}
	if err := validatePolicyName(policy.Metadata.Name); err != nil {
		return nil, "", err
	}
	doc := *policy
	doc.Metadata.Tenant = tenantID
	if _, err := abac.NewPolicyCompiler().Compile(&doc); err != nil {
		return nil, "", &PolicyInvalidError{Name: doc.Metadata.Name, Reason: "compile", Err: err}
	}
	return &doc, tenantID, nil
}

// atomicStore resolves the tenant's store and asserts the guarded-write
// capability every policy write depends on, failing closed without it.
func (s *PolicyService) atomicStore(ctx context.Context, tenantID string) (kvstore.AtomicKVStore, error) {
	store, err := s.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, &PolicyStoreUnsupportedError{Tenant: tenantID}
	}
	return atomicStore, nil
}

// batchStore resolves the tenant's store and asserts the guarded batch a
// counted create commits through, failing closed without it.
func (s *PolicyService) batchStore(ctx context.Context, tenantID string) (kvstore.MultiGuardedBatchKVStore, error) {
	store, err := s.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	batch, ok := store.(kvstore.MultiGuardedBatchKVStore)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return nil, &PolicyStoreUnsupportedError{Tenant: tenantID}
	}
	return batch, nil
}

// policyTenant resolves the tenant a request acts on: the caller's own when
// requested is empty or names it, and a *PolicyCrossTenantError otherwise.
func policyTenant(ctx context.Context, requested string) (string, error) {
	caller := tenant.FromContext(ctx)
	if requested == "" || tenantid.Normalize(requested) == caller {
		return caller, nil
	}
	return "", &PolicyCrossTenantError{CallerTenant: caller, RequestedTenant: requested}
}

// validatePolicyName accepts a name of 1 to maxPolicyNameLen bytes drawn
// from letters, digits, '.', '_' and '-', starting with a letter or digit.
// The name is a key segment, so a '/' or any byte outside the set is refused.
func validatePolicyName(name string) error {
	if name == "" {
		return &PolicyInvalidError{Reason: "policy name is required"}
	}
	if len(name) > maxPolicyNameLen {
		return &PolicyInvalidError{Name: name, Reason: "policy name is longer than 253 bytes"}
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		alnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if alnum || i > 0 && (c == '.' || c == '_' || c == '-') {
			continue
		}
		return &PolicyInvalidError{Name: name, Reason: "policy name must be letters, digits, '.', '_' or '-', starting with a letter or digit"}
	}
	return nil
}

func policyKey(name string) string { return policyKeyPrefix + name }

// decodePolicy decodes one stored record, refusing one that does not decode
// or whose name does not match its key.
func decodePolicy(tenantID, key string, data []byte) (*abac.Policy, error) {
	var p abac.Policy
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, &PolicyCorruptError{Tenant: tenantID, Key: key, Err: err}
	}
	if policyKey(p.Metadata.Name) != key || strings.TrimSpace(p.Metadata.Name) == "" {
		return nil, &PolicyCorruptError{Tenant: tenantID, Key: key, Err: &PolicyInvalidError{Name: p.Metadata.Name, Reason: "record name does not match its key"}}
	}
	return &p, nil
}
