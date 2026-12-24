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

//go:build linux

package fsync

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
)

// leaveOneDescriptor lowers the soft descriptor limit just above the highest
// descriptor now open, fills every free slot below it but one, and returns a
// function that closes the fillers and restores the limit. The next open
// takes the last slot; the one after it fails with EMFILE.
func leaveOneDescriptor(t *testing.T) (restore func()) {
	t.Helper()
	des, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("no /proc/self/fd: %v", err)
	}
	highest := 0
	for _, de := range des {
		if n, err := strconv.Atoi(de.Name()); err == nil && n > highest {
			highest = n
		}
	}
	var prev syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &prev); err != nil {
		t.Fatal(err)
	}
	lowered := prev
	lowered.Cur = uint64(highest) + 32
	if lowered.Cur > prev.Cur {
		t.Skipf("descriptor limit %d leaves no room to lower", prev.Cur)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lowered); err != nil {
		t.Fatal(err)
	}
	var fillers []int
	restore = func() {
		for _, fd := range fillers {
			_ = syscall.Close(fd)
		}
		fillers = nil
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &prev); err != nil {
			t.Errorf("restoring the descriptor limit: %v", err)
		}
	}
	for {
		fd, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if errors.Is(err, syscall.EMFILE) {
			break
		}
		if err != nil {
			restore()
			t.Fatal(err)
		}
		fillers = append(fillers, fd)
	}
	if len(fillers) == 0 {
		restore()
		t.Fatal("no descriptor could be opened below the lowered limit")
	}
	_ = syscall.Close(fillers[len(fillers)-1])
	fillers = fillers[:len(fillers)-1]
	return restore
}

// A directory that opens as a root of its own but cannot then be opened for
// its listing is reported as the failure of that open, nothing is removed
// and the root is not synced.
func TestRemoveAllIn_UnlistableOpenedDirectoryIsReturned(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := openRoot(t, root)
	obs := &removingObserver{}
	defer ObserveForTest(obs)()

	restore := leaveOneDescriptor(t)
	err := RemoveAllIn(r, root, "tree")
	restore()

	var pe *os.PathError
	if !errors.Is(err, syscall.EMFILE) || !errors.As(err, &pe) || pe.Path != "." {
		t.Fatalf("RemoveAllIn = %v, want EMFILE from opening the opened directory itself", err)
	}
	wantEvents(t, obs.events, nil)
	if _, err := os.Lstat(filepath.Join(tree, "a")); err != nil {
		t.Fatalf("entry gone after a failed listing open: %v", err)
	}
}
