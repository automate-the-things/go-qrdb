// Copyright 2026 Jeremy Hahn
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

package service

import (
	"context"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Deliberately weak KDF work factors for the barriers these tests build as
// fixtures. At the production cost their derivations took most of the
// package's CPU time (#2903). Production never reads these values.
const (
	cheapArgon2Time      uint32 = 1
	cheapArgon2MemoryKiB uint32 = 1024
	cheapArgon2Threads   uint8  = 1
	cheapPBKDF2Iters            = 1000
)

// productionKDF is the KDF of the mode the test binary runs in and its
// production work factor: Argon2id, or PBKDF2 under FIPS.
func productionKDF() (seal.KDFVersion, seal.KDFParams) {
	if seal.FIPSEnabled() {
		return seal.KDFPbkdf2SHA256, quicraftseal.DefaultFIPSKDFParams()
	}
	return seal.KDFArgon2id, quicraftseal.DefaultKDFParams()
}

// cheapSoftwareStrategy is seal.NewSoftwareStrategy at a cheap KDF work factor,
// for a test whose subject is not the key derivation. go-quicraft refuses such
// a factor unless its test-only bypass is on, which panics outside a test
// binary. The bypass is process-wide and lasts until t ends, so a test using a
// cheap strategy must not run in parallel. It lifts only the floor: a strategy
// built any other way still derives at the production cost, which
// TestBarrierService_BarrierChangePassphrase_ReunsealsUnderNext pins.
func cheapSoftwareStrategy(t *testing.T, passphrase string) *seal.SoftwareStrategy {
	t.Helper()
	t.Cleanup(quicraftseal.AllowWeakKDFParams())

	ctx := context.Background()
	if seal.FIPSEnabled() {
		s, err := seal.NewSoftwareStrategyFIPS(ctx, []byte(passphrase), cheapPBKDF2Iters)
		if err != nil {
			t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
		}
		return s
	}
	s, err := seal.NewSoftwareStrategyWithParams(ctx, []byte(passphrase), cheapArgon2Time, cheapArgon2MemoryKiB, cheapArgon2Threads)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyWithParams: %v", err)
	}
	return s
}

// cheapDeferredStrategy is seal.NewDeferredSoftwareStrategy at a cheap KDF work
// factor, under the same rules as cheapSoftwareStrategy.
func cheapDeferredStrategy(t *testing.T) *seal.SoftwareStrategy {
	t.Helper()
	t.Cleanup(quicraftseal.AllowWeakKDFParams())

	version, params := productionKDF()
	params.Time, params.Memory, params.Threads = cheapArgon2Time, cheapArgon2MemoryKiB, cheapArgon2Threads
	if version == seal.KDFPbkdf2SHA256 {
		params = quicraftseal.DefaultFIPSKDFParams()
		params.Iterations = cheapPBKDF2Iters
	}
	s, err := seal.NewDeferredSoftwareStrategyWithParams(version, params)
	if err != nil {
		t.Fatalf("NewDeferredSoftwareStrategyWithParams: %v", err)
	}
	return s
}

// cheapPassphraseRegistry resolves the passphrase mode to a
// cheapDeferredStrategy, for a database barrier manager in a test.
func cheapPassphraseRegistry(t *testing.T) seal.StrategyRegistry {
	t.Helper()
	strategy := cheapDeferredStrategy(t)
	version, params := strategy.KDFVersion(), strategy.KDFParams()
	reg := seal.NewStrategyRegistry()
	if err := reg.Register(seal.StrategyPassphrase, func() (seal.SealingStrategy, error) {
		return seal.NewDeferredSoftwareStrategyWithParams(version, params)
	}); err != nil {
		t.Fatalf("register the passphrase strategy: %v", err)
	}
	return reg
}
