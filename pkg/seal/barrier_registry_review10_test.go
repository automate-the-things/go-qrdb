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
	"errors"
	"testing"
)

// valueBackend returns value, with no error, for every Get of key: a nil
// value is how a Pebble store reads a missing key, and a non-nil empty one
// how it reads a stored zero-length value.
type valueBackend struct {
	StorageBackend
	key   string
	value []byte
}

func (b *valueBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if key == b.key {
		return b.value, nil
	}
	return b.StorageBackend.Get(ctx, key)
}

// A present root-key record is validated as the envelope unseal decodes,
// with a strategy: a zero-length value, an empty envelope and one whose
// fields do not decode are refused, so the barrier is not published over a
// root key its ordinary unseal refuses. The backend's missing-key result
// (a nil value) is still an uninitialized tenant (#2615 review 10,
// finding 2).
func TestWithPersistedStrategy_MalformedPresentRecordRefused(t *testing.T) {
	ctx := context.Background()
	configured := []SealingStrategy{NewDeferredSoftwareStrategy()}

	missing := &valueBackend{StorageBackend: NewMemoryBackend(), key: "root-key"}
	if got, err := withPersistedStrategy(ctx, missing, "root-key", configured); err != nil || len(got) != 1 {
		t.Fatalf("missing root key (nil value) = %v, %v; want the configured strategies, no error", strategyIDs(got), err)
	}

	for name, value := range map[string][]byte{
		"zero-length":       {},
		"empty envelope":    []byte(`{}`),
		"undecodable epoch": []byte(`{"strategy":"passphrase","epoch":"one"}`),
	} {
		b := &valueBackend{StorageBackend: NewMemoryBackend(), key: "root-key", value: value}
		got, err := withPersistedStrategy(ctx, b, "root-key", configured)
		if !errors.Is(err, ErrCorruptRootKey) || got != nil {
			t.Errorf("%s root key = %v, %v; want ErrCorruptRootKey and no strategies", name, strategyIDs(got), err)
		}
	}
}
