// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package seal

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

// getFaultBackend fails every Get of failKey with err.
type getFaultBackend struct {
	StorageBackend
	failKey string
	err     error
}

func (b *getFaultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if key == b.failKey {
		return nil, b.err
	}
	return b.StorageBackend.Get(ctx, key)
}

// putSealedStrategy writes a root-key envelope naming id at path.
func putSealedStrategy(t *testing.T, b StorageBackend, path string, id StrategyID) {
	t.Helper()
	blob, err := json.Marshal(map[string]any{"strategy": id})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := b.Put(context.Background(), path, blob); err != nil {
		t.Fatalf("Put(%s): %v", path, err)
	}
}

func strategyIDs(strategies []SealingStrategy) []StrategyID {
	ids := make([]StrategyID, 0, len(strategies))
	for _, st := range strategies {
		ids = append(ids, st.ID())
	}
	return ids
}

func hasStrategy(strategies []SealingStrategy, id StrategyID) bool {
	for _, st := range strategies {
		if st.ID() == id {
			return true
		}
	}
	return false
}

// A persisted none root key does not add the none strategy to a
// registration that does not configure it: the tenant cannot be unsealed
// without credentials or serve plaintext writes (#2615 review 9).
func TestWithPersistedStrategy_NoneNeverAdded(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	putSealedStrategy(t, mem, "root-key", StrategyNone)
	configured := []SealingStrategy{NewDeferredSoftwareStrategy()}
	got, err := withPersistedStrategy(ctx, mem, "root-key", configured)
	if err != nil {
		t.Fatalf("withPersistedStrategy: %v", err)
	}
	if hasStrategy(got, StrategyNone) {
		t.Fatalf("strategies = %v; want none not added", strategyIDs(got))
	}
	// A registration that configures none keeps it.
	got, err = withPersistedStrategy(ctx, mem, "root-key", []SealingStrategy{NewNoneStrategy()})
	if err != nil || !hasStrategy(got, StrategyNone) {
		t.Fatalf("configured none = %v, %v; want kept", strategyIDs(got), err)
	}
}

// A persisted passphrase root key adds the passphrase strategy, so the
// tenant's ordinary unseal finds it.
func TestWithPersistedStrategy_PassphraseAdded(t *testing.T) {
	mem := NewMemoryBackend()
	putSealedStrategy(t, mem, "root-key", StrategyPassphrase)
	got, err := withPersistedStrategy(context.Background(), mem, "root-key", []SealingStrategy{NewNoneStrategy()})
	if err != nil {
		t.Fatalf("withPersistedStrategy: %v", err)
	}
	if !hasStrategy(got, StrategyPassphrase) {
		t.Fatalf("strategies = %v; want passphrase added", strategyIDs(got))
	}
}

// An absent root key (an uninitialized tenant) adds nothing and is no error.
func TestWithPersistedStrategy_AbsentKeyAddsNothing(t *testing.T) {
	configured := []SealingStrategy{NewDeferredSoftwareStrategy()}
	got, err := withPersistedStrategy(context.Background(), NewMemoryBackend(), "root-key", configured)
	if err != nil || len(got) != 1 {
		t.Fatalf("absent root key = %v, %v; want the configured strategies, no error", strategyIDs(got), err)
	}
}

// A root key that cannot be read, or read but not decoded, fails the
// lookup: the barrier must not be published with only its defaults.
func TestWithPersistedStrategy_ReadAndDecodeFailuresRefused(t *testing.T) {
	ctx := context.Background()
	readErr := errors.New("injected root-key read failure")
	mem := NewMemoryBackend()
	putSealedStrategy(t, mem, "root-key", StrategyPassphrase)
	faulty := &getFaultBackend{StorageBackend: mem, failKey: "root-key", err: readErr}
	if got, err := withPersistedStrategy(ctx, faulty, "root-key", nil); !errors.Is(err, readErr) || got != nil {
		t.Fatalf("read failure = %v, %v; want the read error and no strategies", strategyIDs(got), err)
	}
	if err := mem.Put(ctx, "root-key", []byte("{not json")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := withPersistedStrategy(ctx, mem, "root-key", nil); err == nil || got != nil {
		t.Fatalf("undecodable root key = %v, %v; want an error", strategyIDs(got), err)
	}
}
