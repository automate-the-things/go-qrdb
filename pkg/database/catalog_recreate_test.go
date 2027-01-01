package database

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// storeBeforeGenerationCatalog records each create whose store root already
// existed when the catalog was asked to number it.
type storeBeforeGenerationCatalog struct {
	Catalog
	dataDir string

	mu    sync.Mutex
	early []string
}

func (c *storeBeforeGenerationCatalog) Create(ctx context.Context, meta DatabaseMeta) error {
	if _, err := os.Lstat(c.dataDir); err == nil {
		c.mu.Lock()
		c.early = append(c.early, meta.Name+" before its generation")
		c.mu.Unlock()
	}
	err := c.Catalog.Create(ctx, meta)
	if err == nil {
		if _, serr := os.Lstat(c.dataDir); serr == nil {
			c.mu.Lock()
			c.early = append(c.early, meta.Name+" during its catalog write")
			c.mu.Unlock()
		}
	}
	return err
}

func (c *storeBeforeGenerationCatalog) violations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.early...)
}

func wrapGenerationCatalog(t *testing.T, m *Manager, dataDir string) *storeBeforeGenerationCatalog {
	t.Helper()
	inner, err := m.catalog("test")
	if err != nil {
		t.Fatal(err)
	}
	w := &storeBeforeGenerationCatalog{Catalog: inner, dataDir: dataDir}
	m.SetCatalog(w)
	return w
}

// TestCatalog_RecreateAfterDrop_NewGenerationBeforeStore proves invariant
// D3 (docs/plans/923.md, P1 catalog.go:548): a name created again after a
// drop is given a strictly greater generation, and that number is durable in
// the catalog before the create makes any of the store's directories, so a
// store root never exists that no generation accounts for. The re-created
// database holds none of the dropped one's keys.
func TestCatalog_RecreateAfterDrop_NewGenerationBeforeStore(t *testing.T) {
	for _, raft := range []bool{false, true} {
		mode := "standalone"
		if raft {
			mode = "raft"
		}
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			base := t.TempDir()
			node := filepath.Join(base, "node")
			catalogPath := filepath.Join(base, "catalog.json")
			appDir := filepath.Join(base, "app-data")
			cfg := dropCrashConfig(appDir, raft)

			m := newDropCrashManager(t, base, node, catalogPath, raft)
			w := wrapGenerationCatalog(t, m, appDir)
			db, err := m.Create(cfg)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := db.Backend().Put(ctx, []byte("old"), []byte("v1")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			first, err := w.Catalog.Get(ctx, cfg.TenantID, cfg.Name)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if err := m.Drop(ctx, cfg.Name); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			restarted := newDropCrashManager(t, base, node, catalogPath, raft)
			t.Cleanup(func() { _ = restarted.Close() })
			if err := restarted.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			if _, err := os.Lstat(appDir); err == nil {
				t.Fatalf("%s survived the drop", appDir)
			}
			w2 := wrapGenerationCatalog(t, restarted, appDir)
			again, err := restarted.Create(dropCrashConfig(appDir, raft))
			if err != nil {
				t.Fatalf("Create again: %v", err)
			}
			second, err := w2.Catalog.Get(ctx, cfg.TenantID, cfg.Name)
			if err != nil {
				t.Fatalf("Get again: %v", err)
			}
			if second.Generation <= first.Generation {
				t.Fatalf("generation after the re-create = %d, want > %d", second.Generation, first.Generation)
			}
			if v := append(w.violations(), w2.violations()...); len(v) != 0 {
				t.Fatalf("the store root existed %v", v)
			}
			if got, err := again.Backend().Get(ctx, []byte("old")); err != nil || got != nil {
				t.Fatalf("re-created database Get(old) = %q, %v; want no key of the dropped one", got, err)
			}
		})
	}
}
