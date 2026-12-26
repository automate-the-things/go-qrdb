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

// foreignFiles are what an operator keeps in the adopted data directory
// before any database is created in it: relative path to content.
var foreignFiles = map[string]string{
	"operator-notes.txt":   "not the database's",
	"backups/last.tar":     "an operator backup",
	"backups/keep/readme":  "nested foreign file",
	"MANIFEST-not-a-store": "a name a store might use",
}

// laterFiles are what an operator writes into the adopted directory after
// the database was created in it; a drop must leave them too.
var laterFiles = map[string]string{
	"written-after-create.txt": "still not the database's",
	"backups/after/today.tar":  "a later backup",
}

// adoptedPowerLossLayout is one run's tree for an adopted data_dir: the
// node directory, the catalog's pebble store, the adopted directory and
// a second adopted directory for the database not dropped, all under root,
// which the recorder images.
type adoptedPowerLossLayout struct {
	root, node, catalog, adopted, otherAdopted string
	backend                                    database.BackendType
}

func newAdoptedPowerLossLayout(t *testing.T, backend database.BackendType) adoptedPowerLossLayout {
	root := filepath.Join(t.TempDir(), "root")
	return adoptedPowerLossLayout{
		root:         root,
		node:         filepath.Join(root, "node"),
		catalog:      filepath.Join(root, "catalog"),
		adopted:      filepath.Join(root, "adopted"),
		otherAdopted: filepath.Join(root, "adopted-other"),
		backend:      backend,
	}
}

func (l adoptedPowerLossLayout) config(name string) database.DatabaseConfig {
	dir := l.adopted
	if name != database.DropCrashNameForTest {
		dir = l.otherAdopted
	}
	return database.DatabaseConfig{Name: name, Backend: l.backend, DataDir: dir}
}

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// seed writes the foreign files, then creates the dropped database in the
// adopted directory and a second one in its own, each with one
// acknowledged key, writes the later files and closes the databases. It
// returns the dropped database's store root.
func (l adoptedPowerLossLayout) seed(t *testing.T) string {
	t.Helper()
	writeFiles(t, l.adopted, foreignFiles)
	writeFiles(t, l.otherAdopted, foreignFiles)
	ctx := context.Background()
	m, closeAll := database.NewPebbleCatalogManagerForTest(t, l.node, l.catalog)
	store := ""
	for _, name := range []string{database.DropCrashNameForTest, "other"} {
		db, err := m.Create(l.config(name))
		if err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
		if err := db.Backend().Put(ctx, []byte("acked"), []byte(name)); err != nil {
			t.Fatalf("Put %s: %v", name, err)
		}
		if name == database.DropCrashNameForTest {
			store = db.Config().DataDir
		}
	}
	writeFiles(t, l.adopted, laterFiles)
	closeAll()
	if filepath.Dir(store) != l.adopted {
		t.Fatalf("store root %q is not a directory of its own inside the adopted %q", store, l.adopted)
	}
	return store
}

// requireForeignFiles fails unless the adopted directory and every foreign
// file in it are there with their content.
func (l adoptedPowerLossLayout) requireForeignFiles(t *testing.T, when string) {
	t.Helper()
	if fi, err := os.Stat(l.adopted); err != nil || !fi.IsDir() {
		t.Fatalf("%s: the adopted directory is gone: %v", when, err)
	}
	for _, files := range []map[string]string{foreignFiles, laterFiles} {
		for rel, content := range files {
			got, err := os.ReadFile(filepath.Join(l.adopted, rel))
			if err != nil || string(got) != content {
				t.Fatalf("%s: foreign file %s = %q, %v; want %q", when, rel, got, err, content)
			}
		}
	}
}

// dropUnderRecorder opens the seeded tree under a fresh recorder and drops
// the database, cutting the power after boundary cut (0: no cut). It
// returns the boundaries crossed before the drop began and in all, and the
// store's entries when the drop began.
func (l adoptedPowerLossLayout) dropUnderRecorder(t *testing.T, store, imageDir string, cut int) (before, total int, atDrop []string) {
	t.Helper()
	rec := powerloss.New(t, l.root, imageDir)
	m, closeAll := database.NewPebbleCatalogManagerForTest(t, l.node, l.catalog)
	if err := m.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	before = rec.Syncs()
	atDrop = storeEntries(t, store)
	if cut > 0 {
		rec.CutAfter(cut, nil)
	}
	// After the cut the drop may run on or fail: what it does past the
	// cut never reaches the image.
	err := m.Drop(context.Background(), database.DropCrashNameForTest)
	if cut == 0 && err != nil {
		t.Fatalf("Drop: %v", err)
	}
	closeAll()
	return before, rec.Syncs(), atDrop
}

// TestDrop_PowerLoss_FenceDurableBeforeFirstRemove proves invariant D2
// (docs/plans/923.md) with D1 on an adopted data_dir: the drop fence is
// durable before the first store entry is removed, and the foreign files
// of the adopted directory, written before the create and after it,
// survive every image. The database's catalog is
// persisted in pebble and its store comes from the default factory, once
// on pebble and once on the file backend, beside a second database in an
// adopted directory of its own. The power is cut after every sync boundary the
// drop crosses, and each durable image (unsynced removes undone, and kept)
// is restarted: an image that lost any entry of the dropped store holds its
// record fenced or deleted, a restart then completes the drop, and an image
// holding the record unfenced holds the store whole with its acknowledged
// key. The second database keeps its key in every image.
func TestDrop_PowerLoss_FenceDurableBeforeFirstRemove(t *testing.T) {
	for _, backend := range []database.BackendType{database.BackendPebble, database.BackendFile} {
		t.Run(string(backend), func(t *testing.T) {
			base := newAdoptedPowerLossLayout(t, backend)
			baseStore := base.seed(t)
			whole := storeEntries(t, baseStore)
			before, total, _ := base.dropUnderRecorder(t, baseStore, filepath.Join(t.TempDir(), "image"), 0)
			if total <= before {
				t.Fatalf("the drop crossed no sync boundary (%d..%d)", before, total)
			}
			base.requireForeignFiles(t, "after an uncut drop")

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
						runAdoptedPowerLossCut(t, backend, whole, cut, image.img)
					})
				}
			}
		})
	}
}

func runAdoptedPowerLossCut(t *testing.T, backend database.BackendType, whole []string, cut int, img powerloss.Image) {
	l := newAdoptedPowerLossLayout(t, backend)
	store := l.seed(t)
	imageDir := filepath.Join(t.TempDir(), "image")
	_, _, atDrop := l.dropUnderRecorder(t, store, imageDir, cut)
	powerloss.RestoreImage(t, l.root, imageDir, img)
	l.requireForeignFiles(t, "in the restored image")

	// Store entries are named by the engine, not by the run: only those
	// the base run's store held and this run's held when the drop began
	// count (pebble rotates its own log on reopen).
	var owned []string
	for _, name := range atDrop {
		if slices.Contains(whole, name) {
			owned = append(owned, name)
		}
	}
	if len(owned) == 0 {
		t.Fatalf("no store entry of the base run (%v) is in the store when the drop began (%v)", whole, atDrop)
	}
	left := storeEntries(t, store)
	lost := false
	for _, name := range owned {
		if !slices.Contains(left, name) {
			lost = true
		}
	}

	ctx := context.Background()
	m, _ := database.NewPebbleCatalogManagerForTest(t, l.node, l.catalog)
	meta, found := database.CatalogRecordOfManagerForTest(t, m, database.DropCrashNameForTest)
	if lost && found && !meta.Dropping {
		t.Fatalf("the image lost store entries (have %v of %v) but holds the record unfenced", left, owned)
	}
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
	if _, err := os.Stat(store); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the completed drop left its store root %s (record found %v, entries %v): %v", store, found, storeEntries(t, store), err)
	}
	l.requireForeignFiles(t, "after the completed drop")
}
