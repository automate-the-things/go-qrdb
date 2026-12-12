package server

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestHomeCatalog_ListsDatabasesAndTheDedicatedOnes(t *testing.T) {
	home := memory.NewStorage()
	t.Cleanup(func() { _ = home.Close() })
	put := func(name string, meta database.DatabaseMeta) {
		t.Helper()
		v, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		if err := home.Set(HomeCatalogKey("acme", name), v); err != nil {
			t.Fatal(err)
		}
	}
	put("orders", database.DatabaseMeta{Name: "orders"})
	put("vault", database.DatabaseMeta{DataDir: "/data/vault", Barrier: &database.DatabaseBarrierConfig{Enabled: true}})
	put(tenant.DefaultDatabase, database.DatabaseMeta{Name: tenant.DefaultDatabase})
	if err := home.Set(HomeCatalogKey("other", "elsewhere"), []byte("{}")); err != nil {
		t.Fatal(err)
	}

	dbs, err := homeCatalogDatabases(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDatabases: %v", err)
	}
	if want := []string{"orders", tenant.DefaultDatabase, "vault"}; !reflect.DeepEqual(dbs, want) {
		t.Fatalf("databases = %v; want %v", dbs, want)
	}
	dedicated, err := homeCatalogDedicated(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDedicated: %v", err)
	}
	if want := []string{"vault"}; !reflect.DeepEqual(dedicated, want) {
		t.Fatalf("dedicated = %v; want %v", dedicated, want)
	}

	if err := home.Set(HomeCatalogKey("acme", "broken"), []byte("not json")); err != nil {
		t.Fatal(err)
	}
	if _, err := homeCatalogDedicated(home, "acme"); err == nil {
		t.Fatal("homeCatalogDedicated read a corrupt catalog record")
	}
}
