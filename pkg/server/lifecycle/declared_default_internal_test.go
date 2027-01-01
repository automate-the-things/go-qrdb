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
