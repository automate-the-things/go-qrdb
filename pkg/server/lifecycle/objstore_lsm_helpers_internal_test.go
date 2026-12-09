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

package lifecycle

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// The per-database objstore tests' fixtures. The node objstore LSM store
// moved to pkg/localengine with its own copies of these; the per-database
// opener stays here and keeps its fixtures beside its tests.

// objstoreLSMValue is the distinctive value the round trips write under key
// i. The values differ per key and share no four-byte run with the keys, so
// the SSTable's Snappy compression stores the first one as a literal and the
// SSTable bytes on the shared store can be searched for it.
func objstoreLSMValue(i int) string { return fmt.Sprintf("PLAINTEXT_SENTINEL_VALUE#%03d", i) }

const objstoreLSMPassphrase = "objstore-lsm-at-rest-passphrase"

// newObjstoreLSMBarrier builds an initialized barrier over an in-memory
// backend, unsealed unless sealed is set.
func newObjstoreLSMBarrier(t *testing.T, sealed bool) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(objstoreLSMPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)),
		seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "objstore-lsm-root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(objstoreLSMPassphrase))
	if err := barrier.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	switch {
	case sealed && !barrier.IsSealed():
		if err := barrier.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
	case !sealed && barrier.IsSealed():
		if err := barrier.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}
	if barrier.IsSealed() != sealed {
		t.Fatalf("barrier sealed = %v, want %v", barrier.IsSealed(), sealed)
	}
	return barrier
}

func objstoreLSMKey(i int) []byte { return []byte(fmt.Sprintf("objstore-lsm-key-%03d", i)) }
