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

package powerloss

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// TestSyncOfAPreallocatedFileWritesOnlyWhatChanged syncs a preallocated
// segment after each small append, as a WAL does. Each sync must write only
// the chunk the append changed into the image, not the whole segment: a raft
// shard's 64 MiB segment rewritten at every sync stalled the raft node boot
// (sdk/go/node TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode). The image
// must still hold exactly what was synced, including a shrink.
func TestSyncOfAPreallocatedFileWritesOnlyWhatChanged(t *testing.T) {
	base := t.TempDir()
	root, image := filepath.Join(base, "root"), filepath.Join(base, "image")
	r := New(t, root, image)

	const size = 64 * recordChunk
	f, err := os.Create(filepath.Join(root, "segment")) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	want := make([]byte, size)
	if _, err := f.Write(want); err != nil { // preallocated: zeros, all of them written
		t.Fatal(err)
	}
	sync := func() {
		t.Helper()
		if err := fsync.File(f); err != nil {
			t.Fatal(err)
		}
	}
	sync()
	if r.imageWritten != 0 {
		t.Fatalf("a segment of zeros wrote %d blob bytes, want 0 (a sparse extend)", r.imageWritten)
	}

	entry := []byte("entry")
	for i, off := range []int64{0, 17, 3*recordChunk + 9, size - int64(len(entry))} {
		if _, err := f.WriteAt(entry, off); err != nil {
			t.Fatal(err)
		}
		copy(want[off:], entry)
		before := r.imageWritten
		sync()
		if got := r.imageWritten - before; got != recordChunk {
			t.Fatalf("append %d at %d: the sync wrote %d blob bytes, want the one changed chunk (%d)", i, off, got, recordChunk)
		}
	}
	id, err := fileIdentity(f)
	if err != nil {
		t.Fatal(err)
	}
	requireFile(t, filepath.Join(image, blobDir, id), want)

	// A synced shrink shrinks the blob.
	if err := f.Truncate(recordChunk + 3); err != nil {
		t.Fatal(err)
	}
	sync()
	if err := fsync.Dir(root); err != nil {
		t.Fatal(err)
	}
	Restore(t, root, image)
	requireFile(t, filepath.Join(root, "segment"), want[:recordChunk+3])
}

func requireFile(t *testing.T, p string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(p) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s: %d bytes, want %d (equal content: %v)", p, len(got), len(want), len(got) == len(want))
	}
}
