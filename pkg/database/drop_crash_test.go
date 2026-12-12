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
	mu   sync.Mutex
	path string
}

func openDropCrashKV(path string) (*dropCrashKV, error) {
	s := &dropCrashKV{MemoryKVStore: kvstore.NewMemoryKVStore(), path: path}
	data, err := readFileRooted(path)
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

// readFileRooted reads the file at path through an os.Root at its
// directory, so a symlink in that directory cannot redirect the read.
func readFileRooted(path string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	data, err := root.ReadFile(filepath.Base(path))
	if cerr := root.Close(); err == nil {
		err = cerr
	}
	return data, err
}

// selfCmd runs this test binary again with args. Path is the running
// executable as os.Executable reports it, so there is no PATH lookup and no
// shell; every argument the callers pass is a compile-time literal.
func selfCmd(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	return &exec.Cmd{Path: exe, Args: append([]string{exe}, args...)}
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
// durable catalog at catalogPath, as a node (re)starting would.
func newDropCrashManager(t *testing.T, node, catalogPath string, raft bool) *Manager {
	t.Helper()
	store, err := openDropCrashKV(catalogPath)
	if err != nil {
		t.Fatalf("open the catalog store: %v", err)
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	f := &rootedFactory{node: node, roots: map[string]*string{}}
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
		got, err := readFileRooted(filepath.Join(dir, name))
		if err != nil || string(got) != "not the database's: "+name {
			t.Fatalf("%s: foreign %s = %q, %v; want it intact", when, name, got, err)
		}
	}
	if got := entryNames(t, dir); !equalStrings(got, want) {
		t.Fatalf("%s: entries of the adopted data_dir = %v, want only the foreign %v", when, got, want)
	}
}

// statErr is the error of os.Stat(path).
func statErr(path string) error {
	_, err := os.Stat(path)
	return err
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
	node := t.TempDir()
	catalogPath := filepath.Join(t.TempDir(), "catalog.json")
	appDir := filepath.Join(t.TempDir(), "app-data")
	foreign := []string{"operator-notes.txt", filepath.Join("keep", "x")}
	foreignTop := []string{"keep", "operator-notes.txt"}
	writeForeign(t, appDir, foreign...)

	m := newDropCrashManager(t, node, catalogPath, raft)
	db, err := m.Create(dropCrashConfig(appDir, raft))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	acked := map[string]string{}
	for i := range 8 {
		k, v := fmt.Sprintf("acked-%d", i), fmt.Sprintf("value-%d", i)
		if err := db.Backend().Put(context.Background(), []byte(k), []byte(v)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
		acked[k] = v
	}
	// Put in the root by someone else while the database is live: no
	// record names them, so no drop, killed or not, may remove them.
	live := []string{"added-live.txt", filepath.Join("live-dir", "y")}
	writeForeign(t, appDir, live...)
	foreign = append(foreign, live...)
	foreignTop = []string{"added-live.txt", "keep", "live-dir", "operator-notes.txt"}
	if err := m.Close(); err != nil {
		t.Fatalf("Close before the child: %v", err)
	}
	if got := entryNames(t, appDir); len(got) <= len(foreignTop) {
		t.Fatalf("entries before the drop = %v, want the store's beside the foreign ones", got)
	}

	cmd := selfCmd(t, "-test.run=^TestDrop_KillMidRemoval_RestartCompletesOrKeeps$")
	cmd.Env = append(os.Environ(),
		dropCrashChildEnv+"=1",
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
	restarted := newDropCrashManager(t, node, catalogPath, raft)
	if err := restarted.OpenAll(context.Background()); err != nil {
		t.Fatalf("%s: OpenAll after the restart: %v", when, err)
	}
	for _, name := range foreign {
		if _, err := os.Stat(filepath.Join(appDir, name)); err != nil {
			t.Fatalf("%s: foreign %s after the restart: %v, want it kept", when, name, err)
		}
	}
	kept, getErr := restarted.GetIgnoringFence(dropCrashName)
	var notFound *NotFoundError
	switch {
	case getErr == nil:
		// Killed before the drop removed any store entry, the database is
		// kept whole: it serves every acknowledged key after the restart.
		if !done && step == string(dropStepFenced) {
			for k, want := range acked {
				got, err := kept.Backend().Get(context.Background(), []byte(k))
				if err != nil || string(got) != want {
					t.Fatalf("%s: kept database's acknowledged %s = %q, %v; want %q", when, k, got, err, want)
				}
			}
		}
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
	// The completed drop leaves no store entry of the database: its data
	// directory holds only the foreign files, and its catalog directory is
	// gone, or, killed between the catalog delete and the directory's
	// removal, holds only the adopted-roots record a later create merges.
	requireForeign(t, when+", after the retried drop", appDir, foreign, foreignTop)
	if dbDir := restarted.dbDir("", dropCrashName); !errors.Is(statErr(dbDir), os.ErrNotExist) {
		left := entryNames(t, dbDir)
		if done || step != string(dropStepCatalogDeleted) || !equalStrings(left, []string{adoptedRootsFile}) {
			t.Fatalf("%s: catalog directory after the completed drop holds %v, want it removed", when, left)
		}
	}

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
		append(foreign, "added-later.txt"), []string{"added-later.txt", "added-live.txt", "keep", "live-dir", "operator-notes.txt"})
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
	m := newDropCrashManager(t, os.Getenv(dropCrashNodeEnv), os.Getenv(dropCrashCatalogEnv), os.Getenv(dropCrashRaftEnv) == "true")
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
