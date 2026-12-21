//go:build unix || windows

package main

import (
	"errors"
	"testing"
)

// Two starts on one data directory: the second is refused while the first
// holds it, so it never reaches the boot restore's trail preflight or its
// cleanup, and is admitted once the first releases it.
func TestLockDataDir_SecondHolderIsRefused(t *testing.T) {
	dir := t.TempDir()
	release, err := lockDataDir(dir)
	if err != nil {
		t.Fatalf("lockDataDir: %v", err)
	}
	if _, err := lockDataDir(dir); !errors.Is(err, errDataDirInUse) {
		t.Fatalf("second lockDataDir = %v, want %v", err, errDataDirInUse)
	}
	release()
	again, err := lockDataDir(dir)
	if err != nil {
		t.Fatalf("lockDataDir after release: %v", err)
	}
	again()
}
