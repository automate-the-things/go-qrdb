// Copyright (c) 2026 Jeremy Hahn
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

// Pending-marker tests: the uncommitted-set discard and the marker cleanup
// beside a committed set, including the removals that fail.

package clustertls_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
)

// squatNonEmptyDir puts a non-empty directory at path, so os.Remove of path
// fails with ENOTEMPTY for every caller, root included.
func squatNonEmptyDir(t *testing.T, path string) {
	t.Helper()
	if err := os.RemoveAll(path); err != nil {
		t.Fatalf("remove %s: %v", path, err)
	}
	if err := os.MkdirAll(filepath.Join(path, "child"), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
}

func requireWriteError(t *testing.T, err error, wantPath string) {
	t.Helper()
	var we *clustertls.WriteError
	if !errors.As(err, &we) {
		t.Fatalf("err = %v (%T), want *clustertls.WriteError", err, err)
	}
	if we.Path != wantPath {
		t.Fatalf("WriteError.Path = %q, want %q", we.Path, wantPath)
	}
}

// An uncommitted set (marker present, ca.pem absent) is discarded: every file
// of it and the marker go, and LoadFromDir reports no cached material.
func TestLoadFromDirDiscardsUncommittedSet(t *testing.T) {
	dir := persistedMaterial(t)
	if err := os.Remove(filepath.Join(dir, "ca.pem")); err != nil {
		t.Fatalf("remove ca.pem: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, clustertls.PendingMaterialFile), nil, 0o600); err != nil {
		t.Fatalf("write marker: %v", err)
	}

	m, err := clustertls.LoadFromDir(dir)
	if err != nil || m != nil {
		t.Fatalf("LoadFromDir = %v, %v; want nil, nil", m, err)
	}
	for _, name := range []string{"ca-key.pem", "node-key.pem", "node-cert.pem", clustertls.PendingMaterialFile} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s left after the discard (%v)", name, err)
		}
	}
	// A second load sees an empty directory, not a partial set.
	if m, err := clustertls.LoadFromDir(dir); err != nil || m != nil {
		t.Fatalf("second LoadFromDir = %v, %v; want nil, nil", m, err)
	}
}

// A file of the uncommitted set that cannot be removed fails the load with a
// WriteError naming it, and the marker stays so the next boot retries.
func TestLoadFromDirReportsUndeletableUncommittedFile(t *testing.T) {
	dir := persistedMaterial(t)
	if err := os.Remove(filepath.Join(dir, "ca.pem")); err != nil {
		t.Fatalf("remove ca.pem: %v", err)
	}
	pending := filepath.Join(dir, clustertls.PendingMaterialFile)
	if err := os.WriteFile(pending, nil, 0o600); err != nil {
		t.Fatalf("write marker: %v", err)
	}
	stuck := filepath.Join(dir, "node-key.pem")
	squatNonEmptyDir(t, stuck)

	m, err := clustertls.LoadFromDir(dir)
	if m != nil {
		t.Fatalf("LoadFromDir returned material %v beside an error", m)
	}
	requireWriteError(t, err, stuck)
	if _, err := os.Lstat(pending); err != nil {
		t.Fatalf("marker gone after a failed discard: %v", err)
	}
}

// A committed set whose marker cannot be removed fails the load: leaving the
// marker would make a later loss of ca.pem read as an uncommitted set.
func TestLoadFromDirReportsUndeletableMarkerBesideCommittedSet(t *testing.T) {
	dir := persistedMaterial(t)
	pending := filepath.Join(dir, clustertls.PendingMaterialFile)
	squatNonEmptyDir(t, pending)

	m, err := clustertls.LoadFromDir(dir)
	if m != nil {
		t.Fatalf("LoadFromDir returned material %v beside an error", m)
	}
	requireWriteError(t, err, pending)
	if _, err := os.Lstat(filepath.Join(dir, "ca.pem")); err != nil {
		t.Fatalf("committed ca.pem touched by the failed load: %v", err)
	}
}

// A committed set with a stale marker file loads whole and loses the marker.
func TestLoadFromDirRemovesStaleMarkerBesideCommittedSet(t *testing.T) {
	dir := persistedMaterial(t)
	pending := filepath.Join(dir, clustertls.PendingMaterialFile)
	if err := os.WriteFile(pending, nil, 0o600); err != nil {
		t.Fatalf("write marker: %v", err)
	}
	m, err := clustertls.LoadFromDir(dir)
	if err != nil || m == nil {
		t.Fatalf("LoadFromDir = %v, %v; want the committed set", m, err)
	}
	if _, err := os.Lstat(pending); !os.IsNotExist(err) {
		t.Fatalf("marker left beside a committed set (%v)", err)
	}
}

// PersistMaterial refuses to start a set when its marker cannot be written.
func TestPersistMaterialReportsUnwritableMarker(t *testing.T) {
	dir := t.TempDir()
	pending := filepath.Join(dir, clustertls.PendingMaterialFile)
	squatNonEmptyDir(t, pending)
	mat, err := clustertls.GenerateCABundle("spiffe://test.cluster/node/127.0.0.1:1")
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}
	err = clustertls.PersistMaterial(mat, dir)
	requireWriteError(t, err, pending)
	if _, err := os.Lstat(filepath.Join(dir, "ca.pem")); !os.IsNotExist(err) {
		t.Fatalf("ca.pem written without a marker (%v)", err)
	}
}
