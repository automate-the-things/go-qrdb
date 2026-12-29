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

package service

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
)

func TestLeaseExpiryOptions_DefaultsYieldCheckpointAndGrace(t *testing.T) {
	opts, err := LeaseExpiryOptions(&mockHost{}, 1, config.LeaseConfig{})
	if err != nil {
		t.Fatalf("LeaseExpiryOptions: %v", err)
	}
	if len(opts) != 2 {
		t.Fatalf("options = %d, want 2 (checkpoint and failover grace)", len(opts))
	}
}

func TestLeaseExpiryOptions_ExplicitValues(t *testing.T) {
	cfg := config.LeaseConfig{CheckpointInterval: "250ms", FailoverGrace: "2s"}
	if _, err := LeaseExpiryOptions(&mockHost{}, 1, cfg); err != nil {
		t.Fatalf("LeaseExpiryOptions: %v", err)
	}
}

func TestLeaseExpiryOptions_RejectsUnparsableInterval(t *testing.T) {
	cfg := config.LeaseConfig{CheckpointInterval: "soon"}
	if _, err := LeaseExpiryOptions(&mockHost{}, 1, cfg); err == nil {
		t.Fatal("expected an error for an unparsable checkpoint interval")
	}
}

func TestLeaseExpiryOptions_RejectsUnparsableGrace(t *testing.T) {
	cfg := config.LeaseConfig{FailoverGrace: "later"}
	if _, err := LeaseExpiryOptions(&mockHost{}, 1, cfg); err == nil {
		t.Fatal("expected an error for an unparsable failover grace")
	}
}
