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

package credentials

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CustodyClass names who can read a credential's value at rest in the
// backend that keeps it. It is recorded with every credential version,
// returned with every read and written to the credential audit record.
type CustodyClass string

const (
	// CustodyPlatform: the value is held under this platform's own keys
	// (the barrier store); no provider can read it.
	CustodyPlatform CustodyClass = "platform"

	// CustodyProviderEnvelope: the provider stores the value, wrapped
	// under a key the provider holds (an envelope the provider can open).
	CustodyProviderEnvelope CustodyClass = "provider-envelope"

	// CustodyProviderPlaintext: the provider stores the value and reads it
	// in the clear.
	CustodyProviderPlaintext CustodyClass = "provider-plaintext"
)

// Valid reports whether c is one of the three custody classes.
func (c CustodyClass) Valid() bool {
	switch c {
	case CustodyPlatform, CustodyProviderEnvelope, CustodyProviderPlaintext:
		return true
	default:
		return false
	}
}

// orPlatform returns c, or CustodyPlatform for a record that carries no
// class: every record written before backends existed was written by the
// local barrier store.
func (c CustodyClass) orPlatform() CustodyClass {
	if c == "" {
		return CustodyPlatform
	}
	return c
}

// LocalBackend is the name of the built-in backend: the barrier store the
// node binds, which keeps every value under the platform's keys. It is the
// default when Config.Backend is empty.
const LocalBackend = "local"

// localProvider is the provider the local backend reports.
const localProvider = "qrdb"

// BackendDescriptor describes the backend a credential service keeps its
// values in.
type BackendDescriptor struct {
	// Name is the name the backend is registered under.
	Name string `json:"name"`

	// Provider names who operates the storage (for example "qrdb" for the
	// local barrier store, or a cloud provider's secret manager).
	Provider string `json:"provider"`

	// Custody is the custody class of every value the backend keeps.
	Custody CustodyClass `json:"custody"`
}

// Backend keeps a credential service's records. The service writes every
// record (values, version history, rotation metadata and claims) through
// the Store a backend opens, using the Store's guarded batch for every
// conditional write, so versions, rotation and the rotation claim behave
// the same on every backend; the exported conformance suite in
// pkg/credentials/credtest proves a backend does.
type Backend interface {
	// Descriptor returns the backend's name, provider and custody class.
	// It must not change over the backend's life.
	Descriptor() BackendDescriptor

	// Open returns the Store the service keeps tenant's records in, given
	// the local store the node binds (the system or the tenant's home
	// store). tenant is the tenant's stable id (tenantid.System for the
	// system service), the same on every node: a remote backend keeps each
	// tenant's records apart under it, so two tenants storing one name never
	// see each other's value while the nodes of one tenant share it
	// (NamespacedStore does that over one deployment). The local backend
	// returns local itself, already the tenant's own; a remote backend
	// returns a Store over its provider, and may keep what it needs of its
	// own in local. Open is called once for every store the service binds.
	Open(tenant string, local Store) (Store, error)
}

// BackendFactory builds a registered backend from the options configured
// for it (Config.BackendOptions). It is called once, when the credential
// service is constructed.
type BackendFactory func(options map[string]string) (Backend, error)

// backendRegistry holds the registered backends by name.
var backendRegistry = struct {
	mu        sync.RWMutex
	factories map[string]BackendFactory
}{factories: map[string]BackendFactory{
	LocalBackend: func(map[string]string) (Backend, error) { return localBackend{}, nil },
}}

// RegisterBackend registers factory under name, so a Config naming it
// builds its backend. It refuses an empty name, a nil factory and a name
// already registered (the built-in "local" included) with
// *InvalidBackendError. Backends are registered at program start, before
// any credential service is constructed.
func RegisterBackend(name string, factory BackendFactory) error {
	if name == "" {
		return &InvalidBackendError{Name: name, Reason: "empty backend name"}
	}
	if factory == nil {
		return &InvalidBackendError{Name: name, Reason: "nil backend factory"}
	}
	backendRegistry.mu.Lock()
	defer backendRegistry.mu.Unlock()
	if _, ok := backendRegistry.factories[name]; ok {
		return &InvalidBackendError{Name: name, Reason: "backend already registered"}
	}
	backendRegistry.factories[name] = factory
	return nil
}

// RegisteredBackends returns the registered backend names, sorted.
func RegisteredBackends() []string {
	backendRegistry.mu.RLock()
	defer backendRegistry.mu.RUnlock()
	names := make([]string, 0, len(backendRegistry.factories))
	for name := range backendRegistry.factories {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// newBackend builds the backend registered under name ("" is the local
// backend). An unregistered name fails with *UnknownBackendError; a factory
// error, a nil backend, or a descriptor whose name differs from the
// registered one or whose custody class is not one of the three, with
// *InvalidBackendError.
func newBackend(name string, options map[string]string) (Backend, error) {
	if name == "" {
		name = LocalBackend
	}
	backendRegistry.mu.RLock()
	factory, ok := backendRegistry.factories[name]
	backendRegistry.mu.RUnlock()
	if !ok {
		return nil, &UnknownBackendError{Name: name, Registered: RegisteredBackends()}
	}
	b, err := factory(options)
	if err != nil {
		return nil, &InvalidBackendError{Name: name, Reason: "factory failed", Cause: err}
	}
	if b == nil || isTypedNil(b) {
		return nil, &InvalidBackendError{Name: name, Reason: "factory returned no backend"}
	}
	d := b.Descriptor()
	if d.Name != name {
		return nil, &InvalidBackendError{Name: name, Reason: "descriptor names backend " + d.Name}
	}
	if !d.Custody.Valid() {
		return nil, &InvalidBackendError{Name: name, Reason: "unknown custody class " + string(d.Custody)}
	}
	return b, nil
}

// localBackend is the built-in backend: the bound barrier store itself.
type localBackend struct{}

func (localBackend) Descriptor() BackendDescriptor {
	return BackendDescriptor{Name: LocalBackend, Provider: localProvider, Custody: CustodyPlatform}
}

func (localBackend) Open(_ string, local Store) (Store, error) { return local, nil }

// withBackend makes a derived service share b (already built) instead of
// building the one its Config names, so ForTenant opens each tenant's home
// store through the backend the node started with.
func withBackend(b Backend) Option {
	return func(s *CredentialService) { s.backend = b }
}

// resolveBackend builds the backend cfg names, unless an option already
// set one. The manual strategy keeps values in memory, not in a store, so
// it accepts only the local backend.
func (s *CredentialService) resolveBackend(cfg *Config) error {
	if s.backend == nil {
		var name string
		var options map[string]string
		if cfg != nil {
			name, options = cfg.Backend, cfg.BackendOptions
		}
		b, err := newBackend(name, options)
		if err != nil {
			return err
		}
		s.backend = b
	}
	if d := s.backend.Descriptor(); s.strategy == StrategyManual && d.Name != LocalBackend {
		return &InvalidBackendError{Name: d.Name, Reason: "the manual strategy keeps values in memory and takes only the local backend"}
	}
	return nil
}

// Backend returns the descriptor of the backend the service keeps its
// values in.
func (s *CredentialService) Backend() BackendDescriptor {
	return s.backend.Descriptor()
}

// tenantID is the tenant the service serves: tenantid.System unless
// ForTenant derived it for another tenant.
func (s *CredentialService) tenantID() string {
	if tenantid.IsSystem(s.tenant) {
		return tenantid.System
	}
	return s.tenant
}

// openStore passes st, the store being bound, through the service's
// backend for the tenant the service serves. A nil st stays nil (an unbound service).
func (s *CredentialService) openStore(st Store) (Store, error) {
	if st == nil {
		return nil, nil
	}
	opened, err := s.backend.Open(s.tenantID(), st)
	if err != nil {
		return nil, &OperationError{Op: "open credential backend " + s.backend.Descriptor().Name, Cause: err}
	}
	if opened == nil || isTypedNilStore(opened) {
		return nil, &OperationError{Op: "open credential backend " + s.backend.Descriptor().Name, Cause: ErrNilStore}
	}
	if _, local := s.backend.(localBackend); !local {
		if gate, ok := st.(sealReporter); ok {
			// A remote backend's store does not pass through the bound
			// store, so it would serve values while the node is sealed:
			// every call keeps the bound store's seal check.
			return sealCheckedStore{Store: opened, gate: gate}, nil
		}
	}
	return opened, nil
}

// sealReporter is a bound store that reports the node's seal state (the
// seal barrier itself, or a data-plane store gated on it).
type sealReporter interface {
	IsSealed() bool
}

// sealCheckedStore is the store a non-local backend opens, gated on the
// seal state of the store the node bound: every call is refused with
// seal.ErrSealed while that store reports sealed, and a read that a seal
// overtakes in flight returns no bytes.
type sealCheckedStore struct {
	Store
	gate sealReporter
}

func (s sealCheckedStore) open() error {
	if s.gate.IsSealed() {
		return seal.ErrSealed
	}
	return nil
}

func (s sealCheckedStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.open(); err != nil {
		return nil, err
	}
	b, err := s.Store.Get(ctx, key)
	if sealErr := s.open(); sealErr != nil {
		clear(b)
		return nil, sealErr
	}
	return b, err
}

func (s sealCheckedStore) Put(ctx context.Context, key string, value []byte) error {
	if err := s.open(); err != nil {
		return err
	}
	return s.Store.Put(ctx, key, value)
}

func (s sealCheckedStore) Delete(ctx context.Context, key string) error {
	if err := s.open(); err != nil {
		return err
	}
	return s.Store.Delete(ctx, key)
}

func (s sealCheckedStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := s.open(); err != nil {
		return nil, err
	}
	keys, err := s.Store.List(ctx, prefix)
	if sealErr := s.open(); sealErr != nil {
		return nil, sealErr
	}
	return keys, err
}

func (s sealCheckedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	return s.Store.PutIfAbsent(ctx, key, value)
}

func (s sealCheckedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	return s.Store.CompareAndSwap(ctx, key, expected, next)
}

func (s sealCheckedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	return s.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

// HasGuardedBatch reports what the opened store reports.
func (s sealCheckedStore) HasGuardedBatch() bool {
	return kvstore.HasGuardedBatch(s.Store)
}

// custody is the class the service records with every version it writes.
func (s *CredentialService) custody() CustodyClass {
	return s.backend.Descriptor().Custody
}

// NamespacedStore returns a view of st that keeps every key under its own
// namespace: a remote backend whose provider deployment serves every tenant
// returns NamespacedStore(deployment, tenant) from Open, so each tenant's
// records stay apart in the one deployment. namespace must not be empty or
// hold a "/", so no namespace is a prefix of another's keys.
func NamespacedStore(st Store, namespace string) (Store, error) {
	if st == nil || isTypedNilStore(st) {
		return nil, ErrNilStore
	}
	if namespace == "" || strings.Contains(namespace, "/") {
		return nil, &InvalidNamespaceError{Namespace: namespace}
	}
	return namespacedStore{inner: st, prefix: namespacePrefix + namespace + "/"}, nil
}

// namespacePrefix leads every key a NamespacedStore writes.
const namespacePrefix = "__ns/"

// InvalidNamespaceError reports a NamespacedStore namespace that is empty
// or holds a "/".
type InvalidNamespaceError struct{ Namespace string }

func (e *InvalidNamespaceError) Error() string {
	return "credentials: store namespace " + strconv.Quote(e.Namespace) + ` is empty or holds a "/"`
}

// namespacedStore is the Store NamespacedStore returns.
type namespacedStore struct {
	inner  Store
	prefix string
}

func (n namespacedStore) Get(ctx context.Context, key string) ([]byte, error) {
	return n.inner.Get(ctx, n.prefix+key)
}

func (n namespacedStore) Put(ctx context.Context, key string, value []byte) error {
	return n.inner.Put(ctx, n.prefix+key, value)
}

func (n namespacedStore) Delete(ctx context.Context, key string) error {
	return n.inner.Delete(ctx, n.prefix+key)
}

func (n namespacedStore) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := n.inner.List(ctx, n.prefix+prefix)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if rest, ok := strings.CutPrefix(k, n.prefix); ok {
			out = append(out, rest)
		}
	}
	return out, nil
}

func (n namespacedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return n.inner.PutIfAbsent(ctx, n.prefix+key, value)
}

func (n namespacedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return n.inner.CompareAndSwap(ctx, n.prefix+key, expected, next)
}

func (n namespacedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	g := make([]kvstore.Guard, len(guards))
	for i, guard := range guards {
		g[i] = guard
		g[i].Key = n.prefix + guard.Key
	}
	w := make([]kvstore.KV, len(writes))
	for i, write := range writes {
		w[i] = write
		w[i].Key = n.prefix + write.Key
	}
	return n.inner.PutAllIfAllUnchanged(ctx, g, w)
}

// recordCustody stamps the service's custody class on meta's current
// version, reporting whether the record changed. A record with no class
// reads as platform, so the local backend leaves such a record as it is
// and writes no record the local path did not write before.
func (s *CredentialService) recordCustody(meta *credentialMeta) bool {
	c := s.custody()
	if meta.Custody.orPlatform() == c {
		return false
	}
	meta.Custody = c
	return true
}

// custodyOf returns the custody class recorded for version of the
// credential meta describes (0 is the current version).
func (m *credentialMeta) custodyOf(version uint64) CustodyClass {
	if m == nil {
		return CustodyPlatform
	}
	if version == 0 || version == m.CurrentVersion {
		return m.Custody.orPlatform()
	}
	for _, h := range m.History {
		if h.Version == version {
			return h.Custody.orPlatform()
		}
	}
	return m.Custody.orPlatform()
}
