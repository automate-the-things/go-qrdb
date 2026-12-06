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

package clustertls_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// powerLossDirs returns a fresh recorder root and image dir, and the data dir
// under root PersistMaterial has to create, the way a node's first boot does.
func powerLossDirs(t *testing.T) (root, image, dataDir string) {
	t.Helper()
	base := t.TempDir()
	root, image = filepath.Join(base, "root"), filepath.Join(base, "image")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	return root, image, filepath.Join(root, "data")
}

// newMaterial returns a fresh set: a first node's (with the CA key) or a
// joined node's (without it).
func newMaterial(t *testing.T, withCAKey bool) *clustertls.Material {
	t.Helper()
	m, err := clustertls.GenerateCABundle("spiffe://test.cluster/node/127.0.0.1:63001")
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}
	if !withCAKey {
		m.CAKeyPEM = nil
	}
	return m
}

// sameMaterial reports how got differs from want, or "" when it does not.
func sameMaterial(got, want *clustertls.Material) string {
	for _, f := range []struct {
		name      string
		got, want []byte
	}{
		{"ca.pem", got.CACertPEM, want.CACertPEM},
		{"ca-key.pem", got.CAKeyPEM, want.CAKeyPEM},
		{"node-cert.pem", got.CertPEM, want.CertPEM},
		{"node-key.pem", got.KeyPEM, want.KeyPEM},
	} {
		if !bytes.Equal(f.got, f.want) {
			return fmt.Sprintf("%s holds %d bytes, want the %d persisted", f.name, len(f.got), len(f.want))
		}
	}
	return ""
}

// TestPersistMaterial_PowerLoss_LeavesNoneOrAll cuts the power at every sync
// boundary of PersistMaterial into a data dir it has to create, and boots
// from what the cut leaves: LoadFromDir must find either no material, so the
// next boot generates a set and persists it, or the whole set it was given.
// A set it refuses (*PartialMaterialError), or one with an empty or stale
// file, is a node that never boots again or boots with keys that do not match.
func TestPersistMaterial_PowerLoss_LeavesNoneOrAll(t *testing.T) {
	for _, tc := range []struct {
		name      string
		withCAKey bool
	}{
		{"first node", true},
		{"joined node", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMaterial(t, tc.withCAKey)

			root, image, dataDir := powerLossDirs(t)
			r := powerloss.New(t, root, image)
			if err := clustertls.PersistMaterial(m, dataDir); err != nil {
				t.Fatalf("PersistMaterial: %v", err)
			}
			total := r.Syncs()
			powerloss.Restore(t, root, image)
			got, err := clustertls.LoadFromDir(dataDir)
			if err != nil || got == nil {
				t.Fatalf("after a completed PersistMaterial and a power loss: LoadFromDir = %v, %v; want the set", got, err)
			}
			if diff := sameMaterial(got, m); diff != "" {
				t.Fatalf("after a completed PersistMaterial and a power loss: %s", diff)
			}

			for n := 1; n <= total; n++ {
				t.Run(fmt.Sprintf("cut-%d", n), func(t *testing.T) {
					root, image, dataDir := powerLossDirs(t)
					r := powerloss.New(t, root, image)
					r.CutAfter(n, nil)
					if err := clustertls.PersistMaterial(m, dataDir); err != nil {
						t.Fatalf("PersistMaterial: %v", err)
					}
					if !r.Cut() {
						t.Fatalf("no cut at boundary %d of %d", n, total)
					}
					powerloss.Restore(t, root, image)

					got, err := clustertls.LoadFromDir(dataDir)
					if err != nil {
						t.Fatalf("boot after the cut: LoadFromDir: %v", err)
					}
					if got != nil {
						if diff := sameMaterial(got, m); diff != "" {
							t.Fatalf("boot after the cut: %s", diff)
						}
						// A committed set keeps no marker, so a later loss
						// of ca.pem is refused as corruption, not discarded.
						if _, err := os.Lstat(filepath.Join(dataDir, clustertls.PendingMaterialFile)); !os.IsNotExist(err) {
							t.Fatalf("boot after the cut: %s left beside a committed set (%v)", clustertls.PendingMaterialFile, err)
						}
						return
					}

					// No material: the boot generates a new set and
					// persists it over whatever the cut left.
					next := newMaterial(t, tc.withCAKey)
					if err := clustertls.PersistMaterial(next, dataDir); err != nil {
						t.Fatalf("PersistMaterial after the cut: %v", err)
					}
					got, err = clustertls.LoadFromDir(dataDir)
					if err != nil || got == nil {
						t.Fatalf("second boot: LoadFromDir = %v, %v; want the regenerated set", got, err)
					}
					if diff := sameMaterial(got, next); diff != "" {
						t.Fatalf("second boot: %s", diff)
					}
				})
			}
		})
	}
}

// TestPersistCA_PowerLoss_LeavesNoneOrAll is the same for PersistCA and
// LoadCAFromDir: either no cached CA or the CA it was given.
func TestPersistCA_PowerLoss_LeavesNoneOrAll(t *testing.T) {
	m := newMaterial(t, true)

	root, image, dataDir := powerLossDirs(t)
	r := powerloss.New(t, root, image)
	if err := clustertls.PersistCA(m.CACertPEM, m.CAKeyPEM, dataDir); err != nil {
		t.Fatalf("PersistCA: %v", err)
	}
	total := r.Syncs()
	powerloss.Restore(t, root, image)
	certPEM, keyPEM, err := clustertls.LoadCAFromDir(dataDir)
	if err != nil || !bytes.Equal(certPEM, m.CACertPEM) || !bytes.Equal(keyPEM, m.CAKeyPEM) {
		t.Fatalf("after a completed PersistCA and a power loss: LoadCAFromDir = %d, %d bytes, %v; want the %d, %d persisted",
			len(certPEM), len(keyPEM), err, len(m.CACertPEM), len(m.CAKeyPEM))
	}

	for n := 1; n <= total; n++ {
		t.Run(fmt.Sprintf("cut-%d", n), func(t *testing.T) {
			root, image, dataDir := powerLossDirs(t)
			r := powerloss.New(t, root, image)
			r.CutAfter(n, nil)
			if err := clustertls.PersistCA(m.CACertPEM, m.CAKeyPEM, dataDir); err != nil {
				t.Fatalf("PersistCA: %v", err)
			}
			if !r.Cut() {
				t.Fatalf("no cut at boundary %d of %d", n, total)
			}
			powerloss.Restore(t, root, image)

			certPEM, keyPEM, err := clustertls.LoadCAFromDir(dataDir)
			if err != nil {
				t.Fatalf("boot after the cut: LoadCAFromDir: %v", err)
			}
			if certPEM == nil && keyPEM == nil {
				return
			}
			if !bytes.Equal(certPEM, m.CACertPEM) || !bytes.Equal(keyPEM, m.CAKeyPEM) {
				t.Fatalf("boot after the cut: LoadCAFromDir = %d, %d bytes; want none or the %d, %d persisted",
					len(certPEM), len(keyPEM), len(m.CACertPEM), len(m.CAKeyPEM))
			}
		})
	}
}
