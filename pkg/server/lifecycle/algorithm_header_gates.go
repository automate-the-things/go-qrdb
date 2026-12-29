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

package lifecycle

import (
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// keyWrapAlgorithmHeaderRequired is the key-wrap-algorithm-header activation
// check for host, which the built-in "software" provider wraps no key before:
// a member that predates the header cannot unwrap the result.
func keyWrapAlgorithmHeaderRequired(host service.Host) func() error {
	return featureRequired(host, featuregate.KeyWrapAlgorithmHeader)
}

// keyWrapRegistryFor returns the key-wrap registry a service on host is given,
// and what releases it. injected is the composer's registry, and keyDir the
// service's key directory, used when there is none.
//
// On a host that gates nothing that is injected itself. Otherwise every
// keywrap.SoftwareProvider the registry resolves refuses to wrap until the
// feature is active, one a composer registered included; unwrapping, and every
// other provider, is untouched. A nil registry leaves the service its default:
// without a key directory that is a refusal of its own.
func keyWrapRegistryFor(host service.Host, injected keywrap.Registry, keyDir string) (keywrap.Registry, func() error) {
	release := func() error { return nil }
	required := keyWrapAlgorithmHeaderRequired(host)
	if required == nil {
		return injected, release
	}
	if injected != nil {
		return &headerGatedRegistry{Registry: injected, required: required}, release
	}
	if keyDir == "" {
		return nil, release
	}
	software := &lazySoftwareProvider{keyDir: keyDir}
	registry := keywrap.NewRegistry()
	// A new registry has no provider this one could collide with.
	_ = registry.Register(keywrap.SoftwareProviderID, software.open)
	return &headerGatedRegistry{Registry: registry, required: required}, software.close
}

// backupKeyWrapRegistryFor is keyWrapRegistryFor for the backup service on
// host. Until the backup-algorithm-header feature is active every provider of
// the registry refuses to wrap, one registered later included: an encrypted
// backup wraps its key before it reads a shard, so none is written that a
// member cannot restore. A plaintext backup has no envelope and is not held
// back, and neither is a restore.
func backupKeyWrapRegistryFor(host service.Host, injected keywrap.Registry, keyDir string) (keywrap.Registry, func() error) {
	registry, release := keyWrapRegistryFor(host, injected, keyDir)
	required := featureRequired(host, featuregate.BackupAlgorithmHeader)
	if required == nil {
		return registry, release
	}
	if registry == nil {
		// The service's own registry would leave a provider it is given
		// outside the check, so this one stands in with the same refusal.
		registry = keywrap.NewRegistry()
		// A new registry has no provider this one could collide with.
		_ = registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
			return nil, &service.BackupKeyDirNotConfiguredError{}
		})
	}
	return &headerGatedRegistry{Registry: registry, required: required, everyProvider: true}, release
}

// headerGatedRegistry is a key-wrap registry whose software providers, or all
// of them with everyProvider, wrap only while required allows it.
type headerGatedRegistry struct {
	keywrap.Registry
	required      func() error
	everyProvider bool
}

// LookupFactory returns the factory registered under id, with a provider the
// activation check is for put behind it.
func (r *headerGatedRegistry) LookupFactory(id string) (keywrap.ProviderFactory, error) {
	factory, err := r.Registry.LookupFactory(id)
	if err != nil {
		return nil, err
	}
	return func() (keywrap.Provider, error) {
		provider, err := factory()
		if err != nil {
			return nil, err
		}
		if _, ok := provider.(*keywrap.SoftwareProvider); !ok && !r.everyProvider {
			return provider, nil
		}
		return &headerGatedProvider{Provider: provider, required: r.required}, nil
	}, nil
}

// headerGatedProvider is a provider that wraps only while required allows it.
type headerGatedProvider struct {
	keywrap.Provider
	required func() error
}

// Wrap refuses with *feature.NotActiveError before the feature is active.
func (p *headerGatedProvider) Wrap(ctx context.Context, keyRef string, dek []byte) ([]byte, error) {
	if err := p.required(); err != nil {
		return nil, err
	}
	return p.Provider.Wrap(ctx, keyRef, dek)
}

// lazySoftwareProvider opens the software provider over keyDir at its first
// use and keeps it, or the error: the provider holds its directory open, so
// one per call would leak a descriptor per call.
type lazySoftwareProvider struct {
	keyDir string

	mu       sync.Mutex
	provider *keywrap.SoftwareProvider
	err      error
}

func (l *lazySoftwareProvider) open() (keywrap.Provider, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.provider == nil && l.err == nil {
		l.provider, l.err = keywrap.NewSoftwareProvider(l.keyDir)
	}
	if l.err != nil {
		return nil, l.err
	}
	return l.provider, nil
}

// close releases the key directory, if it was ever opened.
func (l *lazySoftwareProvider) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.provider == nil {
		return nil
	}
	return l.provider.Close()
}
