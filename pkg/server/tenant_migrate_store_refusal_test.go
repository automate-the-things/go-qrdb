package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// boundStores is a backend factory whose record bindings place each listed
// database's store, encrypted under its tenant barrier, at a directory of
// its own, as lifecycle.LocalBindingFactory does; it materializes none.
type boundStores struct {
	roots map[string]string // database name -> data root
}

func (f *boundStores) Create(database.DatabaseConfig, string) (database.Backend, error) {
	return nil, errors.New("boundStores creates no backend")
}

func (f *boundStores) Close() error { return nil }

func (f *boundStores) RecordBinding(cfg database.DatabaseConfig) (*database.Binding, error) {
	root, ok := f.roots[cfg.Name]
	if !ok {
		return nil, nil
	}
	return &database.Binding{
		TenantID: cfg.TenantID, Database: cfg.Name, Backend: cfg.Backend,
		DataRoot: root, Encryptor: database.EncryptorTenant,
	}, nil
}

// A tenant database store the migration cannot read refuses the migration
// at its re-encryption: the migration fails naming the step, rolls back,
// and leaves the store where it was; a later migration is not wedged.
func TestTenantHostRegistry_MigrateEncryption_UnreadableDatabaseStoreFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	for _, tc := range []struct {
		backend database.BackendType
		sub     string
	}{
		{database.BackendPebble, "pebble"},
		{database.BackendFile, "file"},
	} {
		t.Run(string(tc.backend), func(t *testing.T) {
			ctx := context.Background()
			_, hostReg, homes, _ := admittedHomesFixture(t)

			catalog, err := database.NewKVCatalog(kvstore.NewMemoryKVStore(), homeCatalogHomes{homes: homes, tenantID: "vt"})
			if err != nil {
				t.Fatalf("NewKVCatalog: %v", err)
			}
			root := t.TempDir()
			store := filepath.Join(root, tc.sub)
			if err := os.Mkdir(store, 0o700); err != nil {
				t.Fatal(err)
			}
			factory := &boundStores{roots: map[string]string{"orders": root}}
			mgr := database.NewManager(slog.New(slog.DiscardHandler), t.TempDir(), database.WithBackendFactory(factory))
			mgr.SetCatalog(catalog)
			hostReg.databases.Store(mgr)

			home, err := homes.HomeStore(ctx, "vt")
			if err != nil {
				t.Fatalf("HomeStore: %v", err)
			}
			record, err := json.Marshal(database.DatabaseMeta{Name: "orders", TenantID: "vt", Backend: tc.backend})
			if err != nil {
				t.Fatal(err)
			}
			if err := home.Put(ctx, database.CatalogKey("vt", "orders"), record); err != nil {
				t.Fatalf("seed catalog record: %v", err)
			}

			if err := os.Chmod(store, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(store, 0o700) })

			err = hostReg.MigrateEncryption(ctx, "vt", passphraseMigration(ctx))
			var hostErr *TenantHostError
			if !errors.As(err, &hostErr) || hostErr.Op != "migrate-recode-databases" || hostErr.TenantID != "vt" {
				t.Fatalf("MigrateEncryption over an unreadable %s store = %v, want the migrate-recode-databases refusal", tc.backend, err)
			}
			if _, statErr := os.Lstat(store); statErr != nil {
				t.Fatalf("the refused migration must leave the store in place: %v", statErr)
			}
			if _, statErr := os.Lstat(store + database.KeyedDirSuffix); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("the refused migration must remove its keyed staging copy, stat = %v", statErr)
			}

			// The rollback finished the journal: once the store reads, the
			// tenant migrates.
			if err := os.Chmod(store, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(store); err != nil {
				t.Fatal(err)
			}
			if err := hostReg.MigrateEncryption(ctx, "vt", passphraseMigration(ctx)); err != nil {
				t.Fatalf("MigrateEncryption after the refusal: %v", err)
			}
		})
	}
}
