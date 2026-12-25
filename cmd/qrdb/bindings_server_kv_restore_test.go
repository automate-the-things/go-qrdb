//go:build qrdb_embedded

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

package main

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// TestStartLocalNode_KVRestoreFailureFailsStart proves the embedded server's
// explicit KV engine checks the index catalog restore at start
// (go-qrdb#2677), as sdk.NewEmbeddedKVStore does: storage whose catalog
// record cannot be restored fails the start with an SMOpenError rather than
// serve an engine that refuses every write and index read, and the same
// storage without that record starts.
func TestStartLocalNode_KVRestoreFailureFailsStart(t *testing.T) {
	for name, record := range map[string][]byte{
		"undecodable catalog record": {0xff},
		"no catalog record":          nil,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			stg, err := file.New(filepath.Join(dir, "file"))
			if err != nil {
				t.Fatalf("open file storage: %v", err)
			}
			if record != nil {
				if err := stg.Set(index.CatalogKey("by_name"), record); err != nil {
					t.Fatalf("seed catalog record: %v", err)
				}
			}
			if err := stg.Close(); err != nil {
				t.Fatalf("close file storage: %v", err)
			}

			b := &EmbeddedServerBinding{}
			t.Cleanup(func() {
				if b.storage != nil {
					_ = b.storage.Close()
				}
			})
			lb, err := b.startLocalNode(&EmbeddedConfig{StorageBackend: "file", StoreEngine: "kv", DataDir: dir}, nil)
			if record == nil {
				if err != nil || lb == nil {
					t.Fatalf("startLocalNode = (%v, %v), want a started backend", lb, err)
				}
				return
			}
			var openErr *SMOpenError
			if !errors.As(err, &openErr) || lb != nil {
				t.Fatalf("startLocalNode over an unrestorable catalog = (%v, %v), want an SMOpenError", lb, err)
			}
		})
	}
}
