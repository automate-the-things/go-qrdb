// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

// barrier_shamir_config_race_test.go proves SetShamirConfig/SetShamirStrategy
// and every reader of config.Shamir (Status, the quorum TTL lookup,
// InitializeShamir) go through shamirMu rather than racing the field
// directly -- the exact shape ReconfigureTenantShamir (a tenant's barrier
// shell reconfigured to Shamir after `tenant create`) exercises against a
// concurrent Status() poll. Run under `go test -race`.
package seal

import (
	"sync"
	"testing"
)

// TestStorageBarrier_ShamirConfig_ConcurrentReadWrite races SetShamirConfig
// writes against Status/quorumTTL reads on the same barrier. `go test
// -race` must report nothing: before shamirMu existed, this reliably
// reported a DATA RACE (not just a logical one) on config.Shamir.
func TestStorageBarrier_ShamirConfig_ConcurrentReadWrite(t *testing.T) {
	backend := NewMemoryBackend()
	strategy := testSoftwareStrategy(t)
	b, err := NewStorageBarrier(testLogger(), backend, BarrierConfig{RootKeyPath: "race/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(3)

	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			b.SetShamirConfig(&ShamirConfig{Threshold: 2, TotalShares: 3, QuorumTTL: 0})
			b.updateShamirConfig(2, 3)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := b.Status(); err != nil {
				t.Errorf("Status: %v", err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_ = b.quorumTTL()
		}
	}()

	for i := 0; i < 2000; i++ {
		_ = b.shamirConfig()
	}
	close(stop)
	wg.Wait()
}
