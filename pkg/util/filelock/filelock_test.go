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

//go:build !integration

package filelock

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func openTemp(t *testing.T) (*File, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "LOCK")
	l, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, path
}

func TestOpen_CreatesPrivateFile(t *testing.T) {
	_, path := openTemp(t)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if got := info.Mode().Perm(); got&0o077 != 0 && runtime.GOOS != "windows" {
		t.Fatalf("lock file mode = %v, want no group/other access", got)
	}
}

func TestOpen_MissingDirectoryIsTypedError(t *testing.T) {
	_, err := Open(filepath.Join(t.TempDir(), "absent", "LOCK"))
	var fe *Error
	if !errors.As(err, &fe) || fe.Op != "open" {
		t.Fatalf("Open error = %v, want *Error with Op open", err)
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open error does not unwrap to os.ErrNotExist: %v", err)
	}
}

func TestLock_ExcludesAnotherHolderUntilUnlock(t *testing.T) {
	first, path := openTemp(t)
	second, err := Open(path)
	if err != nil {
		t.Fatalf("Open second: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })

	if err := first.Lock(); err != nil {
		t.Fatalf("first Lock: %v", err)
	}
	acquired := make(chan error, 1)
	go func() { acquired <- second.Lock() }()

	select {
	case err := <-acquired:
		t.Fatalf("second Lock returned (%v) while the first holder held the lock", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := first.Unlock(); err != nil {
		t.Fatalf("first Unlock: %v", err)
	}
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("second Lock: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("second Lock did not proceed after the first holder unlocked")
	}
	if err := second.Unlock(); err != nil {
		t.Fatalf("second Unlock: %v", err)
	}
}

func TestLock_ReleasedByClose(t *testing.T) {
	first, path := openTemp(t)
	second, err := Open(path)
	if err != nil {
		t.Fatalf("Open second: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })

	if err := first.Lock(); err != nil {
		t.Fatalf("first Lock: %v", err)
	}
	acquired := make(chan error, 1)
	go func() { acquired <- second.Lock() }()
	if err := first.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("second Lock: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("closing the holder did not release the lock")
	}
}

func TestLock_AfterCloseIsTypedError(t *testing.T) {
	l, path := openTemp(t)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	err := l.Lock()
	var fe *Error
	if !errors.As(err, &fe) || fe.Op != "lock" || fe.Path != path || fe.Unwrap() == nil {
		t.Fatalf("Lock after Close = %v, want *Error with Op lock, Path %q and a cause", err, path)
	}
}


func TestTryLock_RefusedWhileAnotherHolds_GrantedAfterUnlock(t *testing.T) {
	first, path := openTemp(t)
	second, err := Open(path)
	if err != nil {
		t.Fatalf("Open second: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })

	if ok, err := first.TryLock(); !ok || err != nil {
		t.Fatalf("first TryLock = %v, %v; want true, nil", ok, err)
	}
	if ok, err := second.TryLock(); ok || err != nil {
		t.Fatalf("second TryLock while first holds = %v, %v; want false, nil", ok, err)
	}
	if err := first.Unlock(); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
	if ok, err := second.TryLock(); !ok || err != nil {
		t.Fatalf("second TryLock after Unlock = %v, %v; want true, nil", ok, err)
	}
}

func TestTryLock_AfterCloseIsTypedError(t *testing.T) {
	l, path := openTemp(t)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ok, err := l.TryLock()
	var fe *Error
	if ok || !errors.As(err, &fe) || fe.Op != "lock" || fe.Path != path || fe.Unwrap() == nil {
		t.Fatalf("TryLock after Close = %v, %v; want false and *Error with Op lock", ok, err)
	}
}


func TestFromFile_LocksTheAdoptedFile(t *testing.T) {
	held, path := openTemp(t)
	if ok, err := held.TryLock(); !ok || err != nil {
		t.Fatalf("TryLock = %v, %v; want true, nil", ok, err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	adopted := FromFile(f)
	t.Cleanup(func() { _ = adopted.Close() })
	if ok, err := adopted.TryLock(); ok || err != nil {
		t.Fatalf("adopted TryLock while held = %v, %v; want false, nil", ok, err)
	}
	if err := held.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if ok, err := adopted.TryLock(); !ok || err != nil {
		t.Fatalf("adopted TryLock after Close = %v, %v; want true, nil", ok, err)
	}
}

func TestUnlock_AfterCloseIsTypedError(t *testing.T) {
	l, path := openTemp(t)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	err := l.Unlock()
	var fe *Error
	if !errors.As(err, &fe) || fe.Op != "unlock" || fe.Path != path || fe.Unwrap() == nil {
		t.Fatalf("Unlock after Close = %v, want *Error with Op unlock, Path %q and a cause", err, path)
	}
}

func TestClose_Twice_IsTypedError(t *testing.T) {
	l, path := openTemp(t)
	if err := l.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	err := l.Close()
	var fe *Error
	if !errors.As(err, &fe) || fe.Op != "close" || fe.Path != path {
		t.Fatalf("second Close = %v, want *Error with Op close and Path %q", err, path)
	}
	if !errors.Is(err, os.ErrClosed) {
		t.Fatalf("second Close does not unwrap to os.ErrClosed: %v", err)
	}
	if want := "filelock: close " + path + ": " + fe.Err.Error(); err.Error() != want {
		t.Fatalf("second Close message = %q, want %q", err.Error(), want)
	}
}
