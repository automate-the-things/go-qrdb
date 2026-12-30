// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

//go:build unix && !integration

package pinfile

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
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
	other.Uid++
	err = checkAccess(nil, sysInfo{FileInfo: fi, sys: &other})
	if err == nil || !strings.Contains(err.Error(), "not the caller") {
		t.Fatalf("another uid's file: want refusal, got %v", err)
	}
	err = checkAccess(nil, sysInfo{FileInfo: fi, sys: nil})
	if err == nil || !strings.Contains(err.Error(), "cannot read the file owner") {
		t.Fatalf("no owner: want refusal, got %v", err)
	}
}

// failingReader yields part of a secret, then err, and keeps the buffer it
// was given so that a test can see what is left in it.
type failingReader struct {
	part string
	err  error
	buf  []byte
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.buf == nil {
		r.buf = p
		return copy(p, r.part), nil
	}
	return 0, r.err
}

func TestRead_ReturnsTheReadError(t *testing.T) {
	errRead := errors.New("read failed")
	r := &failingReader{part: "1234", err: errRead}
	got, err := readSecret(r, 16)
	if !errors.Is(err, errRead) || got != nil {
		t.Fatalf("readSecret = %q, %v; want nil and the read error", got, err)
	}
	for i, b := range r.buf {
		if b != 0 {
			t.Fatalf("byte %d of the secret is left in the buffer after the error", i)
		}
	}
	if runtime.GOOS != "linux" {
		return
	}
	// /proc/self/mem is a regular file, mode 0600 and the caller's own, whose
	// read at offset 0 fails.
	if got, err := Read("/proc/self/mem", 16); !errors.Is(err, syscall.EIO) || got != nil {
		t.Fatalf("Read = %q, %v; want nil and EIO", got, err)
	}
}
