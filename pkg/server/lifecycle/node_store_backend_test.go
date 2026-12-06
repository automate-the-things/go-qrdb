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

package lifecycle_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// TestNewLocalStorage_RefusesStoreOfOtherBackend opens each node store
// backend over a data directory whose root of another backend holds a store,
// and over one whose roots are absent or empty: the first is refused with
// *lifecycle.StoreBackendMismatchError before anything is created, the second
// opens (invariant S1).
func TestNewLocalStorage_RefusesStoreOfOtherBackend(t *testing.T) {
	tests := []struct {
		name       string
		held       string // root holding a store ("" none)
		empty      string // root present and empty ("" none)
		configured database.BackendType
		found      database.BackendType // "" = opens
	}{
		{name: "pebble over file", held: "file", configured: database.BackendPebble, found: database.BackendFile},
		{name: "file over pebble", held: "pebble", configured: database.BackendFile, found: database.BackendPebble},
		{name: "memory over pebble", held: "pebble", configured: database.BackendMemory, found: database.BackendPebble},
		{name: "pebble over objstore-lsm", held: "objstore-lsm", configured: database.BackendPebble, found: database.BackendObjstore},
		{name: "file over objstore bucket", held: "objstore", configured: database.BackendFile, found: database.BackendObjstore},
		{name: "pebble over own store", held: "pebble", configured: database.BackendPebble},
		{name: "pebble over empty file root", empty: "file", configured: database.BackendPebble},
		{name: "file in empty dir", configured: database.BackendFile},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if tt.held != "" {
				if err := os.MkdirAll(filepath.Join(dir, tt.held), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, tt.held, "held"), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tt.empty != "" {
				if err := os.MkdirAll(filepath.Join(dir, tt.empty), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if tt.found != "" {
				// Seed only what the store under test would refuse to
				// sit beside; a pebble "held" file is not a pebble store.
				stg, err := lifecycle.NewLocalStorage(tt.configured, dir, nil, qrdbconfig.StorageConfig{})
				var mismatch *lifecycle.StoreBackendMismatchError
				if !errors.As(err, &mismatch) {
					if stg != nil {
						_ = stg.Close()
					}
					t.Fatalf("NewLocalStorage = %v (%T), want *StoreBackendMismatchError", err, err)
				}
				if mismatch.Found != tt.found || mismatch.Configured != tt.configured || mismatch.DataDir != dir {
					t.Fatalf("mismatch = %+v, want found %s configured %s", mismatch, tt.found, tt.configured)
				}
				return
			}
			if err := lifecycle.CheckNodeStoreBackend(dir, tt.configured); err != nil {
				t.Fatalf("CheckNodeStoreBackend = %v, want nil", err)
			}
		})
	}
}
