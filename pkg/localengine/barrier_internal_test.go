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

package localengine

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

const testBarrierPassphrase = "localengine-at-rest-passphrase"

// newTestBarrier builds an initialized barrier over an in-memory backend,
// sealed when sealed is set and unsealed otherwise.
func newTestBarrier(t *testing.T, sealed bool) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(testBarrierPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)),
		seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "localengine-root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(testBarrierPassphrase))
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
