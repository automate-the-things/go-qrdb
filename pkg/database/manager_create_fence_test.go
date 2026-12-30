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

package database

import (
	"errors"
	"log/slog"
	"testing"
)

func TestManager_FenceCreatesRefusesCreatesUntilReleased(t *testing.T) {
	m := newCatalogManager(slog.Default(), t.TempDir(), WithBackendFactory(NewEmbeddedBackendFactory()))
	t.Cleanup(func() { _ = m.Close() })

	release := m.FenceCreates()
	_, err := m.Create(DatabaseConfig{Name: "billing", Backend: BackendMemory})
	var fenced *CreatesFencedError
	if !errors.As(err, &fenced) || fenced.Name != "billing" {
		t.Fatalf("create under the fence: err = %v, want *CreatesFencedError for billing", err)
	}
	if _, ok := m.databases.Load(keyFor("", "billing")); ok {
		t.Fatal("a fenced create left a database behind")
	}
	release()
	release() // idempotent
	if _, err := m.Create(DatabaseConfig{Name: "billing", Backend: BackendMemory}); err != nil {
		t.Fatalf("create after the fence lifted: %v", err)
	}
}

func TestManager_FenceCreatesWaitsForAnInFlightCreate(t *testing.T) {
	f := &blockingBackendFactory{
		BackendFactory: NewEmbeddedBackendFactory(),
		entered:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	m := newCatalogManager(slog.Default(), t.TempDir(), WithBackendFactory(f))
	t.Cleanup(func() { _ = m.Close() })

	created := make(chan error, 1)
	go func() {
		_, err := m.Create(DatabaseConfig{Name: "billing", Backend: BackendMemory})
		created <- err
	}()
	<-f.entered

	// FenceCreates returns only once the in-flight create has finished: by
	// then the database it created is registered.
	fenced := make(chan bool, 1)
	var release func()
	go func() {
		release = m.FenceCreates()
		_, ok := m.databases.Load(keyFor("", "billing"))
		fenced <- ok
	}()
	select {
	case <-fenced:
		t.Fatal("FenceCreates returned while a create was in flight")
	default:
	}
	close(f.release)
	if err := <-created; err != nil {
		t.Fatalf("in-flight create: %v", err)
	}
	if registered := <-fenced; !registered {
		t.Fatal("FenceCreates returned before the in-flight create committed")
	}
	defer release()
	var refused *CreatesFencedError
	if _, err := m.Create(DatabaseConfig{Name: "orders", Backend: BackendMemory}); !errors.As(err, &refused) {
		t.Fatalf("create after FenceCreates: err = %v, want *CreatesFencedError", err)
	}
}

func TestManager_FenceCreatesNilManager(t *testing.T) {
	var m *Manager
	m.FenceCreates()()
}
