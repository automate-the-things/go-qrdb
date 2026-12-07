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

package database

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// countingWALFS is waldb.DefaultFS() that counts its OpenFile calls and,
// when err is set, fails MkdirAll and OpenFile with it.
type countingWALFS struct {
	waldb.FS
	opens atomic.Int64
	err   error
}

func (f *countingWALFS) MkdirAll(path string, perm fs.FileMode) error {
	if f.err != nil {
		return f.err
	}
	return f.FS.MkdirAll(path, perm)
}

func (f *countingWALFS) OpenFile(name string, flag int, perm fs.FileMode) (waldb.File, error) {
	f.opens.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return f.FS.OpenFile(name, flag, perm)
}

func TestSetDefaultWALFSForTest_SharedWALOpensOnIt(t *testing.T) {
	wfs := &countingWALFS{FS: waldb.DefaultFS()}
	restore := SetDefaultWALFSForTest(wfs)
	wal, err := NewRaftWAL(RaftWALConfig{Dir: t.TempDir(), SystemBarrier: encryptingEpochBarrier(t), UnmarkedFormat: WALFormatBarrier})
	restore()
	if err != nil {
		t.Fatalf("NewRaftWAL: %v", err)
	}
	_ = wal.Close()
	if wfs.opens.Load() == 0 {
		t.Fatal("the shared WAL did not open on the test file system")
	}
	if defaultWALFS() != nil {
		t.Fatal("restore left the test file system in place")
	}
}

func TestSetDefaultWALFSForTest_OpenFailureFailsNewRaftWAL(t *testing.T) {
	errFS := errors.New("wal fs refused")
	t.Cleanup(SetDefaultWALFSForTest(&countingWALFS{FS: waldb.DefaultFS(), err: errFS}))
	wal, err := NewRaftWAL(RaftWALConfig{Dir: t.TempDir(), SystemBarrier: encryptingEpochBarrier(t), UnmarkedFormat: WALFormatBarrier})
	if err == nil {
		_ = wal.Close()
		t.Fatal("NewRaftWAL opened a WAL on a file system that refuses every open")
	}
	if !errors.Is(err, errFS) {
		t.Fatalf("NewRaftWAL error = %v; want it to wrap %v", err, errFS)
	}
}

func TestSetDefaultWALFSForTest_NilClears(t *testing.T) {
	restore := SetDefaultWALFSForTest(&countingWALFS{FS: waldb.DefaultFS()})
	defer restore()
	inner := SetDefaultWALFSForTest(nil)
	if defaultWALFS() != nil {
		t.Fatal("a nil file system did not clear the test file system")
	}
	inner()
	if defaultWALFS() == nil {
		t.Fatal("restore did not bring the previous test file system back")
	}
}

func wantMarkerError(t *testing.T, err error) {
	t.Helper()
	var me *RaftWALMarkerError
	if !errors.As(err, &me) {
		t.Fatalf("claimWALFormat = %v; want a RaftWALMarkerError", err)
	}
}

func TestClaimWALFormat_SameFormatAgain(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 2; i++ {
		if err := claimWALFormat(dir, WALFormatBarrier, WALFormatBarrier); err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
	}
}

func TestClaimWALFormat_MarkerIsADirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, walFormatMarker), 0o700); err != nil {
		t.Fatal(err)
	}
	wantMarkerError(t, claimWALFormat(dir, WALFormatBarrier, WALFormatBarrier))
}

func TestClaimWALFormat_TempMarkerIsADirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, walFormatMarker+".tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	wantMarkerError(t, claimWALFormat(dir, WALFormatBarrier, WALFormatBarrier))
}

func TestClaimWALFormat_RenameSyncFails(t *testing.T) {
	errSync := errors.New("directory sync failed")
	t.Cleanup(fsync.SetForTest(func(string) error { return errSync }))
	err := claimWALFormat(t.TempDir(), WALFormatBarrier, WALFormatBarrier)
	wantMarkerError(t, err)
	if !errors.Is(err, errSync) {
		t.Fatalf("claimWALFormat = %v; want it to wrap %v", err, errSync)
	}
}

func TestClaimWALFormat_PermissionErrors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	t.Run("unreadable directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Chmod(dir, 0o300); err != nil { // #nosec G302 -- a test directory, its bits dropped to drive the error path; a directory needs its search bit
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) }) // #nosec G302 -- restores owner rwx on a test directory so t.TempDir can remove it
		wantMarkerError(t, claimWALFormat(dir, WALFormatBarrier, WALFormatBarrier))
	})
	t.Run("parent not writable", func(t *testing.T) {
		parent := t.TempDir()
		if err := os.Chmod(parent, 0o500); err != nil { // #nosec G302 -- a test directory, its bits dropped to drive the error path; a directory needs its search bit
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(parent, 0o700) }) // #nosec G302 -- restores owner rwx on a test directory so t.TempDir can remove it
		wantMarkerError(t, claimWALFormat(filepath.Join(parent, "wal"), WALFormatBarrier, WALFormatBarrier))
	})
}
