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

package ceremony

import (
	"sort"
	"sync"
)

// ThresholdFactory is a constructor function that returns a
// ThresholdInitializer for a specific vendor.
type ThresholdFactory func() ThresholdInitializer

// ThresholdRegistry manages the registration and lookup of threshold
// initializer implementations by vendor name.
type ThresholdRegistry struct {
	mu        sync.RWMutex
	factories map[string]ThresholdFactory
}

// NewThresholdRegistry creates a new empty ThresholdRegistry.
func NewThresholdRegistry() *ThresholdRegistry {
	return &ThresholdRegistry{
		factories: make(map[string]ThresholdFactory),
	}
}

// Register adds a ThresholdFactory for the given vendor name. If a
// factory is already registered for the vendor, it is replaced.
func (r *ThresholdRegistry) Register(vendor string, factory ThresholdFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.factories[vendor] = factory
}

// Get returns a ThresholdInitializer for the given vendor. It returns
// ErrVendorNotRegistered if no factory is registered for the vendor,
// or ErrVendorNotAvailable if the factory produces an initializer
// that reports itself as not available.
func (r *ThresholdRegistry) Get(vendor string) (ThresholdInitializer, error) {
	r.mu.RLock()
	factory, ok := r.factories[vendor]
	r.mu.RUnlock()
	if !ok {
		return nil, ErrVendorNotRegistered
	}
	initializer := factory()
	if !initializer.Available() {
		return nil, ErrVendorNotAvailable
	}
	return initializer, nil
}

// List returns all registered vendor names in sorted order.
func (r *ThresholdRegistry) List() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	vendors := make([]string, 0, len(r.factories))
	for vendor := range r.factories {
		vendors = append(vendors, vendor)
	}
	sort.Strings(vendors)
	return vendors
}
