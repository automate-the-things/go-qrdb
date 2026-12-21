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

package seal

import (
	"context"
	"errors"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// TestGenerateRecoveryKeys_NoneStrategy_NoRootKey asserts that a barrier in
// no-encryption mode refuses to generate recovery keys: go-quicraft
// v1.0.0-rc.2 keeps no root key under the none strategy, so there is no key
// for a recovery key to wrap, and nothing is written for the recovery
// domain.
func TestGenerateRecoveryKeys_NoneStrategy_NoRootKey(t *testing.T) {
	ctx := context.Background()
	b, backend := newNoneBarrier(t)
	defer func() { _ = b.Close() }()

	res, err := b.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
	if !errors.Is(err, quicraftseal.ErrNoRootKeyAvailable) || res != nil {
		t.Fatalf("GenerateRecoveryKeys on a none barrier = %+v, %v; want ErrNoRootKeyAvailable", res, err)
	}
	exists, err := backend.Exists(ctx, b.wrappedKeyPath(DomainRecovery))
	if err != nil {
		t.Fatalf("Exists: %v", err)
	}
	if exists {
		t.Fatal("a refused recovery-key generation left a recovery blob")
	}
}
