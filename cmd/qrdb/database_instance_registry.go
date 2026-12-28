//go:build qrdb_embedded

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

package main

import (
	"sync"
	"sync/atomic"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	vectorstore "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// embeddedDatabaseInstance holds the resources for a single embedded database.
type embeddedDatabaseInstance struct {
	host          *quicraft.Host
	localBackend  *backend.LocalBackend
	watchHub      *watch.Hub
	vectorStorage *vectorstore.PebbleVectorStorage
}

// Close releases all resources held by the instance.
func (i *embeddedDatabaseInstance) Close() error {
	var firstErr error
	if i.watchHub != nil {
		i.watchHub.Close()
	}
	if i.vectorStorage != nil {
		if err := i.vectorStorage.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if i.host != nil {
		if err := i.host.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if i.localBackend != nil {
		if err := i.localBackend.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// DatabaseInstanceRegistry manages per-database embedded instances using
// a lock-free sync.Map for concurrent access.
type DatabaseInstanceRegistry struct {
	logger    *sdk.ConcreteLogger
	instances sync.Map // name (string) -> *embeddedDatabaseInstance
	count     atomic.Int64
}

// NewDatabaseInstanceRegistry creates a new empty registry.
func NewDatabaseInstanceRegistry(log *sdk.ConcreteLogger) *DatabaseInstanceRegistry {
	return &DatabaseInstanceRegistry{logger: log}
}

// Register adds an instance to the registry. Returns InstanceAlreadyExistsError
// if the name is already registered.
func (r *DatabaseInstanceRegistry) Register(name string, inst *embeddedDatabaseInstance) error {
	if _, loaded := r.instances.LoadOrStore(name, inst); loaded {
		return &InstanceAlreadyExistsError{Name: name}
	}
	r.count.Add(1)
	r.logger.Debug("database instance registered", "name", name)
	return nil
}

// Get returns the instance for the given database name.
func (r *DatabaseInstanceRegistry) Get(name string) (*embeddedDatabaseInstance, error) {
	val, ok := r.instances.Load(name)
	if !ok {
		return nil, &InstanceNotFoundError{Name: name}
	}
	return val.(*embeddedDatabaseInstance), nil //nolint:errcheck // type assertion on a value this container only ever holds
}

// Stop stops and removes a single database instance.
func (r *DatabaseInstanceRegistry) Stop(name string) error {
	val, loaded := r.instances.LoadAndDelete(name)
	if !loaded {
		return &InstanceNotFoundError{Name: name}
	}
	r.count.Add(-1)
	inst := val.(*embeddedDatabaseInstance) //nolint:errcheck // type assertion on a value this container only ever holds
	r.logger.Debug("stopping database instance", "name", name)
	return inst.Close()
}

// StopAll stops and removes all registered instances.
func (r *DatabaseInstanceRegistry) StopAll() error {
	var firstErr error
	r.instances.Range(func(key, value any) bool {
		name := key.(string)                      //nolint:errcheck // type assertion on a value this container only ever holds
		inst := value.(*embeddedDatabaseInstance) //nolint:errcheck // type assertion on a value this container only ever holds
		r.logger.Debug("stopping database instance", "name", name)
		if err := inst.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		r.instances.Delete(key)
		r.count.Add(-1)
		return true
	})
	return firstErr
}

// Count returns the number of registered instances.
func (r *DatabaseInstanceRegistry) Count() int64 {
	return r.count.Load()
}

// Names returns all registered instance names.
func (r *DatabaseInstanceRegistry) Names() []string {
	var names []string
	r.instances.Range(func(key, _ any) bool {
		names = append(names, key.(string)) //nolint:errcheck // type assertion on a value this container only ever holds
		return true
	})
	return names
}
