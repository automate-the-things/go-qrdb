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

package clusterenroll

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// A node added after an activation records the cluster's activations from
// the enrolment reply before the leaf reaches Join, so its data directory
// refuses a binary lacking them before any shard replays (Codex round 30
// P0 at cmd/qrdbd/start.go:3651).
func TestJoinCSRHTTP_RecordsTheClusterActivationsBeforeReturningTheLeaf(t *testing.T) {
	const future = "feature-from-a-newer-release"
	opts := pinnedJoinHTTPServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(JoinResponse{CertPEM: []byte("leaf"), Activated: []string{future}})
	})
	dir := t.TempDir()
	opts.RecordActivated = func(activated []string) error { return recordJoinActivations(dir, activated) }
	_, csrDER := generateTestCSR(t)

	if _, err := JoinCSRHTTP(context.Background(), opts, csrDER, ""); err != nil {
		t.Fatalf("JoinCSRHTTP: %v", err)
	}
	recorded, err := featuregate.ReadLedger(dir)
	if err != nil {
		t.Fatalf("ReadLedger: %v", err)
	}
	if !slices.Contains(recorded, feature.Feature(future)) {
		t.Fatalf("ledger = %v, want it to name %q", recorded, future)
	}
	var unsupported *featuregate.UnsupportedFeatureError
	if err := featuregate.CheckLedger(dir); !errors.As(err, &unsupported) {
		t.Fatalf("CheckLedger after the join = %v, want *UnsupportedFeatureError", err)
	}
}

// A ledger the joiner cannot write fails the join: the leaf never reaches
// Join, so no material is persisted and no shard starts.
func TestJoinCSRHTTP_UnwritableActivationLedgerFailsTheJoin(t *testing.T) {
	opts := pinnedJoinHTTPServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(JoinResponse{CertPEM: []byte("leaf"), Activated: []string{string(featuregate.GuardedWrites)}})
	})
	errLedger := errors.New("ledger unwritable")
	opts.RecordActivated = func([]string) error { return errLedger }
	_, csrDER := generateTestCSR(t)

	cert, err := JoinCSRHTTP(context.Background(), opts, csrDER, "")
	if !errors.Is(err, errLedger) || cert != nil {
		t.Fatalf("JoinCSRHTTP = (%q, %v), want (nil, the ledger error)", cert, err)
	}
}

// An empty activation set leaves no ledger behind.
func TestRecordJoinActivations_NothingActivatedWritesNoLedger(t *testing.T) {
	dir := t.TempDir()
	if err := recordJoinActivations(dir, nil); err != nil {
		t.Fatalf("recordJoinActivations: %v", err)
	}
	if got, err := featuregate.ReadLedger(dir); err != nil || len(got) != 0 {
		t.Fatalf("ReadLedger = (%v, %v), want empty", got, err)
	}
}
