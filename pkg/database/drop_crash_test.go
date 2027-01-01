package database

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// Invariant D2 (docs/plans/923.md): the drop fence is durable before the first
// remove, and a restart completes the drop or leaves the database whole --
// never removing a file the database did not create. These tests drop a
// database on an adopted data_dir (one that held foreign files before the
// create), kill the dropping process with SIGKILL at each removal step, and
// restart: the retried drop must finish and every foreign file must survive.

const (
	dropCrashChildEnv   = "QRDB_DROP_CRASH_CHILD"
	dropCrashBaseEnv    = "QRDB_DROP_CRASH_BASE"
	dropCrashNodeEnv    = "QRDB_DROP_CRASH_NODE"
	dropCrashCatalogEnv = "QRDB_DROP_CRASH_CATALOG"
	dropCrashKillAtEnv  = "QRDB_DROP_CRASH_KILL_AT"
	dropCrashRaftEnv    = "QRDB_DROP_CRASH_RAFT"
	dropCrashName       = "app"
	// dropCrashMaxPoints bounds the kill-point walk; a drop of the test's
	// store reaches far fewer.
	dropCrashMaxPoints = 64
)

// dropCrashKV is a catalog store that survives the process: the memory store
// it wraps is written to one file, atomically and fsynced, after every write.
// It stands in for the node's replicated system store; the code under test is
// the Manager's drop, not the catalog's storage.
type dropCrashKV struct {
	*kvstore.MemoryKVStore
	batch testBatch
	mu    sync.Mutex
	path  string
}

// openDropCrashKV opens the store written to the file path, which is below
// base. A file that does not exist is a new store; base must exist.
func openDropCrashKV(base, path string) (*dropCrashKV, error) {
	s := &dropCrashKV{MemoryKVStore: kvstore.NewMemoryKVStore(), path: path}
	name, err := filepath.Rel(base, path)
	if err != nil {
		return nil, err
	}
	dir, err := os.OpenRoot(base)
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	data, err := dir.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	saved := map[string][]byte{}
	if err := json.Unmarshal(data, &saved); err != nil {
		return nil, err
	}
	for k, v := range saved {
		if err := s.MemoryKVStore.Put(context.Background(), k, v); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// A base that does not exist is an error, and the catalog stays as it was. In
// a base that exists, an absent catalog is a new store.
func TestOpenDropCrashKV_AbsentBaseIsAnError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "catalog.json")
	kept := []byte(`{"k":"dg=="}`)
	if err := os.WriteFile(path, kept, 0o600); err != nil {
		t.Fatal(err)
	}
	if store, err := openDropCrashKV(filepath.Join(dir, "absent"), path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("open with an absent base = %v, want os.ErrNotExist", err)
		if store != nil {
			if err := store.Put(context.Background(), "new", []byte("v")); err != nil {
				t.Errorf("put: %v", err)
			}
		}
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(kept) {
		t.Errorf("the catalog holds %s, want %s", got, kept)
	}
	if _, err := openDropCrashKV(dir, filepath.Join(dir, "new.json")); err != nil {
		t.Errorf("open an absent catalog in a base that exists: %v", err)
	}
}

func (s *dropCrashKV) persist() error {
	saved := map[string][]byte{}
	if err := s.MemoryKVStore.Scan(context.Background(), "", func(k string, v []byte) error {
		saved[k] = append([]byte(nil), v...)
		return nil
	}); err != nil {
		return err
	}
	data, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Dir(s.path), filepath.Base(s.path), data)
}

// persistUndo writes the store's image again after a batch undid writes in
// its memory store directly (testBatch), so a reopen reads the rollback.
func (s *dropCrashKV) persistUndo() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.persist()
}

func (s *dropCrashKV) Put(ctx context.Context, key string, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.MemoryKVStore.Put(ctx, key, value); err != nil {
		return err
	}
	return s.persist()
}

func (s *dropCrashKV) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.MemoryKVStore.Delete(ctx, key); err != nil {
		return err
	}
	return s.persist()
}

func (s *dropCrashKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ok, err := s.MemoryKVStore.PutIfAbsent(ctx, key, value)
	if err != nil || !ok {
		return ok, err
	}
	return true, s.persist()
}

func (s *dropCrashKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ok, err := s.MemoryKVStore.CompareAndDelete(ctx, key, expected)
	if err != nil || !ok {
		return ok, err
	}
	return true, s.persist()
}

func (s *dropCrashKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ok, err := s.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
	if err != nil || !ok {
		return ok, err
	}
	return true, s.persist()
}

// newDropCrashManager opens a Manager over node's data directory and the
// durable catalog at catalogPath, as a node (re)starting would. Both, and the
// data directories of its databases, are below base.
func newDropCrashManager(t *testing.T, base, node, catalogPath string, raft bool) *Manager {
	t.Helper()
	store, err := openDropCrashKV(base, catalogPath)
	if err != nil {
		t.Fatalf("open the catalog store: %v", err)
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	f := &rootedFactory{base: base, node: node, roots: map[string]*string{}}
	m := NewManager(slog.Default(), node, WithBackendFactory(f))
	m.SetCatalog(cat)
	if raft {
		m.SetShardIDClaimer(claimerOver(t, store))
	}
	return m
}

func dropCrashConfig(dataDir string, raft bool) DatabaseConfig {
	cfg := DatabaseConfig{Name: dropCrashName, Backend: BackendPebble, DataDir: dataDir}
	if raft {
		cfg.Raft = &DatabaseRaftConfig{ClusterMode: "none"}
	}
	return cfg
}

// writeForeign puts files that are not the database's into dir.
func writeForeign(t *testing.T, dir string, names ...string) {
	t.Helper()
	for _, name := range names {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("not the database's: "+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// requireForeign fails unless every named foreign file is intact under dir
// and dir holds nothing else at its top level but want.
func requireForeign(t *testing.T, when, dir string, files []string, want []string) {
	t.Helper()
	for _, name := range files {
		got, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // test-owned temp dir
		if err != nil || string(got) != "not the database's: "+name {
			t.Fatalf("%s: foreign %s = %q, %v; want it intact", when, name, got, err)
		}
	}
	if got := entryNames(t, dir); !equalStrings(got, want) {
		t.Fatalf("%s: entries of the adopted data_dir = %v, want only the foreign %v", when, got, want)
	}
}

func TestDrop_KillMidRemoval_RestartCompletesOrKeeps(t *testing.T) {
	if os.Getenv(dropCrashChildEnv) == "1" {
		runDropCrashChild(t)
		return
	}
	for _, raft := range []bool{false, true} {
		mode := "standalone"
		if raft {
			mode = "raft"
		}
		t.Run(mode, func(t *testing.T) {
			var reached []string
			for killAt := 1; killAt <= dropCrashMaxPoints; killAt++ {
				step, killed := killDropAt(t, raft, killAt)
				if !killed {
					if len(reached) == 0 {
						t.Fatal("the drop reached no kill point")
					}
					for _, want := range []dropStepName{dropStepFenced, dropStepStoreEntry, dropStepStoreRoot, dropStepDBDirCleared, dropStepCatalogDeleted} {
						if !containsString(reached, string(want)) {
							t.Fatalf("kill points reached = %v, want %q among them", reached, want)
						}
					}
					return
				}
				reached = append(reached, step)
			}
			t.Fatalf("the drop was still being killed after %d points", dropCrashMaxPoints)
		})
	}
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// killDropAt creates the database on an adopted data_dir, runs its drop in a
// child process killed at the killAt-th drop step, restarts, retries the drop
// and checks D2. It reports the step the child was killed at, and false when
// the drop finished before reaching killAt.
func killDropAt(t *testing.T, raft bool, killAt int) (string, bool) {
	t.Helper()
	base := t.TempDir()
	node := filepath.Join(base, "node")
	catalogPath := filepath.Join(base, "catalog.json")
	appDir := filepath.Join(base, "app-data")
	foreign := []string{"operator-notes.txt", filepath.Join("keep", "x")}
	foreignTop := []string{"keep", "operator-notes.txt"}
	writeForeign(t, appDir, foreign...)

	m := newDropCrashManager(t, base, node, catalogPath, raft)
	if _, err := m.Create(dropCrashConfig(appDir, raft)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close before the child: %v", err)
	}
	if got := entryNames(t, appDir); len(got) <= len(foreignTop) {
		t.Fatalf("entries before the drop = %v, want the store's beside the foreign ones", got)
	}

	// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and every other argument is a compile-time literal. No shell is involved and nothing from outside the process reaches this argv.
	cmd := exec.Command(os.Args[0], "-test.run=^TestDrop_KillMidRemoval_RestartCompletesOrKeeps$")
	cmd.Env = append(os.Environ(),
		dropCrashChildEnv+"=1",
		dropCrashBaseEnv+"="+base,
		dropCrashNodeEnv+"="+node,
		dropCrashCatalogEnv+"="+catalogPath,
		dropCrashKillAtEnv+"="+strconv.Itoa(killAt),
		dropCrashRaftEnv+"="+strconv.FormatBool(raft),
	)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start the child: %v", err)
	}
	step, done := "", false
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		switch {
		case len(fields) == 2 && fields[0] == "kill":
			step = fields[1]
		case len(fields) == 1 && fields[0] == "dropped":
			done = true
		}
	}
	waitErr := cmd.Wait()
	if done {
		if waitErr != nil {
			t.Fatalf("child finished the drop, then exited with %v", waitErr)
		}
	} else {
		var exitErr *exec.ExitError
		if !errors.As(waitErr, &exitErr) {
			t.Fatalf("child exited with %v, want a SIGKILL", waitErr)
		}
		status, ok := exitErr.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL || step == "" {
			t.Fatalf("child exited with %v at step %q, want a SIGKILL at a drop step", waitErr, step)
		}
	}
	when := fmt.Sprintf("kill at %d (%s)", killAt, step)

	// Restart. The database is fenced and whole in the catalog, or gone;
	// the foreign files are intact either way.
	restarted := newDropCrashManager(t, base, node, catalogPath, raft)
	if err := restarted.OpenAll(context.Background()); err != nil {
		t.Fatalf("%s: OpenAll after the restart: %v", when, err)
	}
	for _, name := range foreign {
		if _, err := os.Stat(filepath.Join(appDir, name)); err != nil {
			t.Fatalf("%s: foreign %s after the restart: %v, want it kept", when, name, err)
		}
	}
	_, getErr := restarted.GetIgnoringFence(dropCrashName)
	var notFound *NotFoundError
	switch {
	case getErr == nil:
		if err := restarted.Drop(context.Background(), dropCrashName); err != nil {
			t.Fatalf("%s: retried Drop: %v", when, err)
		}
	case errors.As(getErr, &notFound):
		if !done && step != string(dropStepCatalogDeleted) {
			t.Fatalf("%s: the catalog record is gone before the drop deleted it", when)
		}
	default:
		t.Fatalf("%s: GetIgnoringFence after the restart: %v", when, getErr)
	}
	if _, err := restarted.GetIgnoringFence(dropCrashName); !errors.As(err, &notFound) {
		t.Fatalf("%s: database after the retried drop: %v, want NotFound", when, err)
	}
	requireForeign(t, when+", after the retried drop", appDir, foreign, foreignTop)

	// A create of the name over the same directory, which has gained a
	// foreign file since, and its drop: whatever the crash left of the
	// first database's catalog directory must not cost a foreign file.
	writeForeign(t, appDir, "added-later.txt")
	if _, err := restarted.Create(dropCrashConfig(appDir, raft)); err != nil {
		t.Fatalf("%s: re-Create: %v", when, err)
	}
	if err := restarted.Drop(context.Background(), dropCrashName); err != nil {
		t.Fatalf("%s: Drop of the re-created database: %v", when, err)
	}
	requireForeign(t, when+", after the re-created database's drop", appDir,
		append(foreign, "added-later.txt"), []string{"added-later.txt", "keep", "operator-notes.txt"})
	if _, err := os.Stat(restarted.dbDir("", dropCrashName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: catalog directory after the last drop: %v, want it removed", when, err)
	}
	if err := restarted.Close(); err != nil {
		t.Fatalf("%s: Close: %v", when, err)
	}
	return step, !done
}

// runDropCrashChild reopens the node and drops the database, killing itself
// with SIGKILL at the QRDB_DROP_CRASH_KILL_AT-th drop step after announcing
// it on stdout. A drop that ends first prints "dropped".
func runDropCrashChild(t *testing.T) {
	killAt, err := strconv.Atoi(os.Getenv(dropCrashKillAtEnv))
	if err != nil {
		t.Fatalf("kill point: %v", err)
	}
	m := newDropCrashManager(t, os.Getenv(dropCrashBaseEnv), os.Getenv(dropCrashNodeEnv),
		os.Getenv(dropCrashCatalogEnv), os.Getenv(dropCrashRaftEnv) == "true")
	if err := m.OpenAll(context.Background()); err != nil {
		t.Fatalf("child OpenAll: %v", err)
	}
	reached := 0
	dropStepHook = func(step dropStepName) {
		reached++
		if reached != killAt {
			return
		}
		fmt.Fprintf(os.Stdout, "kill %s\n", step)
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
	if err := m.Drop(context.Background(), dropCrashName); err != nil {
		t.Fatalf("child Drop: %v", err)
	}
	dropStepHook = nil
	fmt.Fprintln(os.Stdout, "dropped")
}

func (s *dropCrashKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.batch.apply(ctx, s, s.MemoryKVStore, guards, writes)
}

func (s *dropCrashKV) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (*dropCrashKV) HasGuardedBatch() bool { return true }
