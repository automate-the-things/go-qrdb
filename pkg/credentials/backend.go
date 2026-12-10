// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package credentials

import (
	"slices"
	"sync"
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

	// Open returns the Store the service keeps its records in, given the
	// local store the node binds (the system or a tenant's home store).
	// The local backend returns local itself; a remote backend returns a
	// Store over its provider, and may keep what it needs of its own in
	// local. Open is called once for every store the service binds.
	Open(local Store) (Store, error)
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
	if b == nil {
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

func (localBackend) Open(local Store) (Store, error) { return local, nil }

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

// openStore passes st, the store being bound, through the service's
// backend. A nil st stays nil (an unbound service).
func (s *CredentialService) openStore(st Store) (Store, error) {
	if st == nil {
		return nil, nil
	}
	opened, err := s.backend.Open(st)
	if err != nil {
		return nil, &OperationError{Op: "open credential backend " + s.backend.Descriptor().Name, Cause: err}
	}
	if opened == nil || isTypedNilStore(opened) {
		return nil, &OperationError{Op: "open credential backend " + s.backend.Descriptor().Name, Cause: ErrNilStore}
	}
	return opened, nil
}

// custody is the class the service records with every version it writes.
func (s *CredentialService) custody() CustodyClass {
	return s.backend.Descriptor().Custody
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
