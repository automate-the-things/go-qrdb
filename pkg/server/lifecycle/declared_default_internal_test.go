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

package lifecycle

import (
	"reflect"
	"strconv"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// storageDefault returns the default tag of a field of the storage section.
func storageDefault(t *testing.T, field string) string {
	t.Helper()
	f, ok := reflect.TypeFor[qrdbconfig.StorageConfig]().FieldByName(field)
	if !ok || f.Tag.Get("default") == "" {
		t.Fatalf("the storage section declares no default for %s", field)
	}
	return f.Tag.Get("default")
}

// TestDeclaredDefault_MaxOpenHomes: storage.max_open_homes declares the limit
// the home pool uses when the key is unset, and zero is still accepted.
func TestDeclaredDefault_MaxOpenHomes(t *testing.T) {
	declared, err := strconv.Atoi(storageDefault(t, "MaxOpenHomes"))
	if err != nil {
		t.Fatal(err)
	}
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:  database.BackendMemory,
		Registry: &seal.BarrierRegistry{},
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes() without a limit = %v", err)
	}
	if homes.pool.limit != declared {
		t.Errorf("the pool holds %d homes when storage.max_open_homes is unset, the key declares %d", homes.pool.limit, declared)
	}
}

// TestDeclaredDefault_ObjstoreProvider: storage.objstore declares the provider
// an objstore node uses when the key is unset.
func TestDeclaredDefault_ObjstoreProvider(t *testing.T) {
	var declared qrdbconfig.ObjstoreConfig
	if err := gocodecyaml.New[qrdbconfig.ObjstoreConfig]().Unmarshal([]byte(storageDefault(t, "Objstore")), &declared); err != nil {
		t.Fatal(err)
	}
	if got, _ := resolveObjstoreSettings(qrdbconfig.ObjstoreConfig{}, t.TempDir()); got != declared.Provider {
		t.Errorf("an unset storage.objstore.provider selects %q, the key declares %q", got, declared.Provider)
	}
}
