package database_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// dropPowerLossLayout is one run's tree: everything a restart reads lives
// under root, which the recorder images.
type dropPowerLossLayout struct {
	root, node, catalog, app, other string
	// backend is the store backend of both databases.
	backend database.BackendType
}

func newDropPowerLossLayout(t *testing.T, backend database.BackendType) dropPowerLossLayout {
	root := filepath.Join(t.TempDir(), "root")
	return dropPowerLossLayout{
		root:    root,
		node:    filepath.Join(root, "node"),
		catalog: filepath.Join(root, "catalog.json"),
		app:     filepath.Join(root, "app-data"),
		other:   filepath.Join(root, "other-data"),
		backend: backend,
	}
}

// seed creates the dropped database and a second one beside it, each with
// one acknowledged key, and closes them so both are on disk whole.
func (l dropPowerLossLayout) seed(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	m := database.NewDropCrashManagerForTest(t, l.node, l.catalog, false)
	for _, cfg := range []database.DatabaseConfig{l.appConfig(), l.otherConfig()} {
		db, err := m.Create(cfg)
		if err != nil {
			t.Fatalf("Create %s: %v", cfg.Name, err)
		}
		if err := db.Backend().Put(ctx, []byte("acked"), []byte(cfg.Name)); err != nil {
			t.Fatalf("Put %s: %v", cfg.Name, err)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func (l dropPowerLossLayout) appConfig() database.DatabaseConfig {
	cfg := database.DropCrashConfigForTest(l.app, false)
	cfg.Backend = l.backend
	return cfg
}

func (l dropPowerLossLayout) otherConfig() database.DatabaseConfig {
	cfg := database.DropCrashConfigForTest(l.other, false)
	cfg.Name = "other"
	cfg.Backend = l.backend
	return cfg
}

// dropUnderRecorder opens the seeded tree under a fresh recorder and drops
// the database, cutting the power after boundary cut (0: no cut). It returns
// the boundaries crossed before the drop began and in all, and the store's
// entries when the drop began.
func (l dropPowerLossLayout) dropUnderRecorder(t *testing.T, imageDir string, cut int) (before, total int, atDrop []string) {
	t.Helper()
	rec := powerloss.New(t, l.root, imageDir)
	m := database.NewDropCrashManagerForTest(t, l.node, l.catalog, false)
	if err := m.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	before = rec.Syncs()
	atDrop = storeEntries(t, l.app)
	if cut > 0 {
		rec.CutAfter(cut, nil)
	}
	// After the cut the drop may run on or fail: what it does past the
	// cut never reaches the image.
	err := m.Drop(context.Background(), database.DropCrashNameForTest)
	if cut == 0 && err != nil {
		t.Fatalf("Drop: %v", err)
	}
	_ = m.Close()
	return before, rec.Syncs(), atDrop
}

func storeEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// TestDrop_PowerLoss_FenceDurableBeforeFirstRemove proves invariant D2
// (docs/plans/923.md): the drop fence is durable before the first store
// entry is removed. The power is cut after every sync boundary a drop
// crosses, and each durable image (unsynced removes undone, and kept) is
// restarted: an image that lost any entry of the dropped store holds its
// record fenced or deleted, a restart then completes the drop, and an image
// that holds the record unfenced holds the store whole with its acknowledged
// key. The database beside it keeps its key in every image. It runs on the
// pebble and the file backend: the file store syncs through filesys.Default,
// which the recorder replaces, so its writes and removals are cut points too.
func TestDrop_PowerLoss_FenceDurableBeforeFirstRemove(t *testing.T) {
	for _, backend := range []database.BackendType{database.BackendPebble, database.BackendFile} {
		t.Run(string(backend), func(t *testing.T) {
			testDropPowerLossFenceDurable(t, backend)
		})
	}
}

func testDropPowerLossFenceDurable(t *testing.T, backend database.BackendType) {
	base := newDropPowerLossLayout(t, backend)
	base.seed(t)
	whole := storeEntries(t, base.app)
	before, total, _ := base.dropUnderRecorder(t, filepath.Join(t.TempDir(), "image"), 0)
	if total <= before {
		t.Fatalf("the drop crossed no sync boundary (%d..%d)", before, total)
	}

	images := []struct {
		name string
		img  powerloss.Image
	}{
		{"drop-unsynced", powerloss.DropUnsynced},
		{"keep-removes", powerloss.DropUnsyncedKeepRemoves},
	}
	for cut := before + 1; cut <= total; cut++ {
		for _, image := range images {
			t.Run(fmt.Sprintf("cut-%d/%s", cut, image.name), func(t *testing.T) {
				l := newDropPowerLossLayout(t, backend)
				l.seed(t)
				imageDir := filepath.Join(t.TempDir(), "image")
				_, _, atDrop := l.dropUnderRecorder(t, imageDir, cut)
				powerloss.RestoreImage(t, l.root, imageDir, image.img)

				// Only entries the store held both at the seed and when the
				// drop began count: pebble rotates its own log on reopen.
				var owned []string
				for _, name := range whole {
					if slices.Contains(atDrop, name) {
						owned = append(owned, name)
					}
				}
				if len(owned) == 0 {
					t.Fatalf("no store entry survives from the seed (%v) to the drop (%v)", whole, atDrop)
				}
				left := storeEntries(t, l.app)
				lost := false
				for _, name := range owned {
					if !slices.Contains(left, name) {
						lost = true
					}
				}
				meta, found := database.CatalogRecordForTest(t, l.catalog, database.DropCrashNameForTest)
				if lost && found && !meta.Dropping {
					t.Fatalf("the image lost store entries (have %v of %v) but holds the record unfenced", left, owned)
				}

				ctx := context.Background()
				m := database.NewDropCrashManagerForTest(t, l.node, l.catalog, false)
				t.Cleanup(func() { _ = m.Close() })
				if err := m.OpenAll(ctx); err != nil {
					t.Fatalf("OpenAll: %v", err)
				}
				other, err := m.Get("other")
				if err != nil {
					t.Fatalf("other after the restart: %v", err)
				}
				if v, err := other.Backend().Get(ctx, []byte("acked")); err != nil || string(v) != "other" {
					t.Fatalf("other's acknowledged key = %q, %v", v, err)
				}

				if found && !meta.Dropping {
					app, err := m.Get(database.DropCrashNameForTest)
					if err != nil {
						t.Fatalf("unfenced database after the restart: %v", err)
					}
					if v, err := app.Backend().Get(ctx, []byte("acked")); err != nil || string(v) != database.DropCrashNameForTest {
						t.Fatalf("unfenced database's acknowledged key = %q, %v", v, err)
					}
					return
				}
				if found {
					if err := m.Drop(ctx, database.DropCrashNameForTest); err != nil {
						t.Fatalf("retried Drop: %v", err)
					}
				}
				var notFound *database.NotFoundError
				if _, err := m.GetIgnoringFence(database.DropCrashNameForTest); !errors.As(err, &notFound) {
					t.Fatalf("dropped database after the restart: %v, want NotFound", err)
				}
			})
		}
	}
}
