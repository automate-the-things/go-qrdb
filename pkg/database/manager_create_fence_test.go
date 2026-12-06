// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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

// TestManager_FenceCreatesReleasingOneOfTwoHoldersKeepsTheFence: two
// migrations (say of two Raft tenants) fence creates at once. The first to
// finish releases its fence -- twice, as release is idempotent -- and a
// create must still be refused while the second migration holds its fence,
// or it could land after that migration enumerated the stores and stay
// under the retired key (Codex round 9, P1 manager.go:194).
func TestManager_FenceCreatesReleasingOneOfTwoHoldersKeepsTheFence(t *testing.T) {
	m := newCatalogManager(slog.Default(), t.TempDir(), WithBackendFactory(NewEmbeddedBackendFactory()))
	t.Cleanup(func() { _ = m.Close() })

	first := m.FenceCreates()
	second := m.FenceCreates()
	first()
	first()
	_, err := m.Create(DatabaseConfig{Name: "billing", Backend: BackendMemory})
	var fenced *CreatesFencedError
	if !errors.As(err, &fenced) {
		t.Fatalf("create while the second fence is held: err = %v, want *CreatesFencedError", err)
	}
	second()
	if _, err := m.Create(DatabaseConfig{Name: "billing", Backend: BackendMemory}); err != nil {
		t.Fatalf("create after both fences lifted: %v", err)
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
