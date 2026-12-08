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

//go:build benchmark

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/test/performance/runmodes"
)

// TestOneRunRefusesOccupiedDir: a node directory an earlier invocation
// initialized is refused before any daemon starts or any file is written.
func TestOneRunRefusesOccupiedDir(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "qrdbd.yaml")
	if err := os.WriteFile(marker, []byte("old"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, err := oneRun(context.Background(), runmodes.ModeStandalone, dir, false, nil, []int{1}, runmodes.DefaultConfig())
	var inUse *runmodes.NodeDirInUseError
	if !errors.As(err, &inUse) {
		t.Fatalf("oneRun on an occupied dir: got %v, want *runmodes.NodeDirInUseError", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "qrdbd.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oneRun wrote into the occupied dir: %v", err)
	}
}
