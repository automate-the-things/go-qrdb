// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build unix

package pinfile

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func writePIN(t *testing.T, body string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pin")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRead_StripsOneTrailingNewline(t *testing.T) {
	for body, want := range map[string]string{
		"1234":     "1234",
		"1234\n":   "1234",
		"1234\r\n": "1234",
		"1234\n\n": "1234\n",
		"":         "",
	} {
		got, err := Read(writePIN(t, body, 0o600), 16)
		if err != nil || string(got) != want {
			t.Fatalf("Read(%q) = %q, %v; want %q", body, got, err, want)
		}
	}
}

func TestRead_RefusesOversize(t *testing.T) {
	if got, err := Read(writePIN(t, "12345678\r\n", 0o600), 8); err != nil || string(got) != "12345678" {
		t.Fatalf("at the bound: %q %v", got, err)
	}
	_, err := Read(writePIN(t, "123456789", 0o600), 8)
	if err == nil || !strings.Contains(err.Error(), "longer than 8 bytes") {
		t.Fatalf("over the bound: want refusal, got %v", err)
	}
}

func TestRead_RefusesSharedSymlinkedAndSpecialFiles(t *testing.T) {
	for _, mode := range []os.FileMode{0o640, 0o604, 0o660} {
		if _, err := Read(writePIN(t, "1234", mode), 16); err == nil || !strings.Contains(err.Error(), "chmod 600") {
			t.Fatalf("mode %04o: want refusal, got %v", mode, err)
		}
	}
	private := writePIN(t, "1234", 0o600)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(private, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(link, 16); err == nil {
		t.Fatal("symlink: want refusal, got nil")
	}
	if _, err := Read(t.TempDir(), 16); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("directory: want refusal, got %v", err)
	}
	if _, err := Read(filepath.Join(t.TempDir(), "absent"), 16); err == nil {
		t.Fatal("absent file: want error, got nil")
	}
	fifo := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	if _, err := Read(fifo, 16); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("fifo: want refusal without blocking, got %v", err)
	}
}

// sysInfo is a private file's FileInfo with Sys replaced, for the owner
// checks a test cannot reach through a file it creates itself.
type sysInfo struct {
	os.FileInfo
	sys any
}

func (i sysInfo) Sys() any { return i.sys }

func TestCheckAccess_RefusesAnotherOwnerAndAnUnreadableOwner(t *testing.T) {
	fi, err := os.Stat(writePIN(t, "1234", 0o600))
	if err != nil {
		t.Fatal(err)
	}
	if err := checkAccess(nil, fi); err != nil {
		t.Fatalf("the caller's private file: want nil, got %v", err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("Sys() is %T, not *syscall.Stat_t", fi.Sys())
	}
	other := *st
	other.Uid = uint32(os.Geteuid()) + 1
	err = checkAccess(nil, sysInfo{FileInfo: fi, sys: &other})
	if err == nil || !strings.Contains(err.Error(), "not the caller") {
		t.Fatalf("another uid's file: want refusal, got %v", err)
	}
	err = checkAccess(nil, sysInfo{FileInfo: fi, sys: nil})
	if err == nil || !strings.Contains(err.Error(), "cannot read the file owner") {
		t.Fatalf("no owner: want refusal, got %v", err)
	}
}

// TestRead_ReturnsTheReadError reads /proc/self/mem: a regular file, mode
// 0600 and the caller's own, whose read at offset 0 fails (EIO on Linux).
func TestRead_ReturnsTheReadError(t *testing.T) {
	const mem = "/proc/self/mem"
	if _, err := os.Stat(mem); err != nil {
		t.Skipf("%s: %v", mem, err)
	}
	got, err := Read(mem, 16)
	if err == nil {
		t.Fatalf("Read(%s) = %q, nil; want the read error", mem, got)
	}
	if got != nil {
		t.Fatalf("Read(%s) returned %q beside its error", mem, got)
	}
}
