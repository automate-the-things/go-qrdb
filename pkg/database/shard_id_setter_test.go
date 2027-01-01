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

package database

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
)

// SetShardIDClaimer with nil clears the claimer: a raft create then refuses as
// a Manager that never had one does.
func TestSetShardIDClaimer_NilClears(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	m.SetShardIDClaimer(testShardClaimer(t))
	m.SetShardIDClaimer(nil)
	_, err := m.Create(DatabaseConfig{Name: "unissued", Backend: BackendMemory, Raft: validRaftConfig(0)})
	var required *ShardIssuerRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("raft create after clearing the claimer = %v, want *ShardIssuerRequiredError", err)
	}
}

func TestClaimShardID_IssuesFromTheClaimer(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	m.SetShardIDClaimer(testShardClaimer(t))
	first, err := m.ClaimShardID(context.Background())
	if err != nil || first == 0 {
		t.Fatalf("ClaimShardID = %d, %v; want a non-zero ID", first, err)
	}
	second, err := m.ClaimShardID(context.Background())
	if err != nil || second == first {
		t.Fatalf("second ClaimShardID = %d, %v; want an ID other than %d", second, err, first)
	}
}

func TestClaimShardID_NoClaimerIsRefused(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	var required *ShardIssuerRequiredError
	if _, err := m.ClaimShardID(context.Background()); !errors.As(err, &required) {
		t.Fatalf("ClaimShardID with no claimer: err = %v, want *ShardIssuerRequiredError", err)
	}
}

// The claimer is set while creates run (a composition wiring a node that is
// already serving): each create sees no claimer or the one set, never a torn
// value. Run under -race.
func TestSetShardIDClaimer_ConcurrentWithCreates(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	claimer := testShardClaimer(t)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.Create(DatabaseConfig{
				Name: "racing-" + strconv.Itoa(i), Backend: BackendMemory, Raft: validRaftConfig(0),
			})
			var required *ShardIssuerRequiredError
			if err != nil && !errors.As(err, &required) {
				t.Errorf("create racing the claimer: %v", err)
			}
		}()
	}
	m.SetShardIDClaimer(claimer)
	wg.Wait()
}
