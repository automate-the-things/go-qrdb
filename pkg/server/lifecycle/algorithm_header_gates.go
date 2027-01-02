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
// On a host that gates nothing that is injected itself. Otherwise the provider
// the registry resolves keywrap.SoftwareProviderID to refuses to wrap until the
// feature is active, whoever registered it and whatever its Go type, and so
// does one that reports that ID under another; unwrapping, and every other
// provider, is untouched. A nil registry leaves the service its default:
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

// headerGatedRegistry is a key-wrap registry whose "software" provider wraps
// only while required allows it.
type headerGatedRegistry struct {
	keywrap.Registry
	required func() error
}

// LookupFactory returns the factory registered under id, with the provider it
// makes put behind the activation check if id, or the provider itself, says it
// is keywrap.SoftwareProviderID. The ID decides and not the Go type: a composer
// may register the built-in provider inside one that logs or measures. The
// provider under that ID is made at its first use and not here, so a wrap the
// check refuses opens no key directory.
func (r *headerGatedRegistry) LookupFactory(id string) (keywrap.ProviderFactory, error) {
	factory, err := r.Registry.LookupFactory(id)
	if err != nil {
		return nil, err
	}
	return func() (keywrap.Provider, error) {
		if id == keywrap.SoftwareProviderID {
			return &headerGatedProvider{open: sync.OnceValues(factory), required: r.required}, nil
		}
		provider, err := factory()
		if err != nil {
			return nil, err
		}
		if provider.ProviderID() != keywrap.SoftwareProviderID {
			return provider, nil
		}
		open := func() (keywrap.Provider, error) { return provider, nil }
		return &headerGatedProvider{open: open, required: r.required}, nil
	}, nil
}

// headerGatedProvider is the provider open returns, which wraps only while
// required allows it. open runs when a call needs the provider, and its error
// is that call's.
type headerGatedProvider struct {
	open     func() (keywrap.Provider, error)
	required func() error
}

// ProviderID returns keywrap.SoftwareProviderID, the one ID that is gated.
func (p *headerGatedProvider) ProviderID() string { return keywrap.SoftwareProviderID }

// Wrap refuses with *feature.NotActiveError before the feature is active, and
// opens the provider only after that.
func (p *headerGatedProvider) Wrap(ctx context.Context, keyRef string, dek []byte) ([]byte, error) {
	if err := p.required(); err != nil {
		return nil, err
	}
	provider, err := p.open()
	if err != nil {
		return nil, err
	}
	return provider.Wrap(ctx, keyRef, dek)
}

// Unwrap opens the provider and unwraps, whether the feature is active or not.
func (p *headerGatedProvider) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	provider, err := p.open()
	if err != nil {
		return nil, err
	}
	return provider.Unwrap(ctx, keyRef, wrapped)
}

// lazySoftwareProvider opens the software provider over keyDir at its first
// use and keeps it: the provider holds its directory open, so one per call
// would leak a descriptor per call. An open that fails is not kept, and the
// next use tries again.
type lazySoftwareProvider struct {
	keyDir string

	mu       sync.Mutex
	provider *keywrap.SoftwareProvider
}

func (l *lazySoftwareProvider) open() (keywrap.Provider, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.provider == nil {
		provider, err := keywrap.NewSoftwareProvider(l.keyDir)
		if err != nil {
			return nil, err
		}
		l.provider = provider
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
