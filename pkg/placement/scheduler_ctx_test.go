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

package placement

import (
	"context"
	"errors"
	"testing"
)

func TestScheduler_CancelledContextPlacesNothing(t *testing.T) {
	s, err := NewScheduler(&mockTopology{})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if p, err := s.Place(ctx, PlaceRequest{TenantID: "t1", Database: "db1", ShardID: 1, RF: 1}); !errors.Is(err, context.Canceled) || p != nil {
		t.Fatalf("Place = (%v, %v), want context.Canceled", p, err)
	}
	existing := &Placement{TenantID: "t1", Database: "db1", ShardID: 1, RF: 1}
	if p, err := s.PlaceAdditional(ctx, existing, 1); !errors.Is(err, context.Canceled) || p != nil {
		t.Fatalf("PlaceAdditional = (%v, %v), want context.Canceled", p, err)
	}
}

func TestScheduler_LoadCeilingOfNoCandidatesIsZero(t *testing.T) {
	s, err := NewScheduler(&mockTopology{})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	if got := s.loadCeiling(nil); got != 0 {
		t.Fatalf("loadCeiling(nil) = %v, want 0", got)
	}
}
