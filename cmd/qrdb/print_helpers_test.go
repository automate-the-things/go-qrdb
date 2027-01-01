//go:build !integration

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

package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// saveOutput redirects outputWriter and outputFormat for the duration of fn,
// then restores them. Returns the captured output.
func saveOutput(format string, fn func()) string {
	buf := &bytes.Buffer{}
	oldWriter := outputWriter
	oldFormat := outputFormat
	defer func() {
		outputWriter = oldWriter
		outputFormat = oldFormat
	}()
	outputWriter = buf
	outputFormat = format
	fn()
	return buf.String()
}

// ---------------------------------------------------------------------------
// printBackupInfo
// ---------------------------------------------------------------------------

func TestPrintBackupInfo_Table_Basic(t *testing.T) {
	info := &transport.BackupInfo{
		ID:          "bk-1",
		Timestamp:   time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Status:      transport.BackupStatusComplete,
		Destination: "/backups",
		Size:        1024,
	}

	out := saveOutput("table", func() {
		if err := printBackupInfo(info); err != nil {
			t.Errorf("printBackupInfo: %v", err)
		}
	})

	if !strings.Contains(out, "bk-1") {
		t.Errorf("expected backup ID in output, got: %q", out)
	}
}

func TestPrintBackupInfo_Table_WithErrorAndMetadata(t *testing.T) {
	info := &transport.BackupInfo{
		ID:           "bk-2",
		Timestamp:    time.Now(),
		ErrorMessage: "write failed",
		Metadata:     map[string]string{"env": "prod"},
	}

	out := saveOutput("table", func() {
		if err := printBackupInfo(info); err != nil {
			t.Errorf("printBackupInfo: %v", err)
		}
	})

	if !strings.Contains(out, "write failed") {
		t.Errorf("expected error message in output, got: %q", out)
	}
	if !strings.Contains(out, "env") {
		t.Errorf("expected metadata key in output, got: %q", out)
	}
}

func TestPrintBackupInfo_JSON(t *testing.T) {
	info := &transport.BackupInfo{ID: "bk-3", Status: transport.BackupStatusComplete}

	out := saveOutput("json", func() {
		if err := printBackupInfo(info); err != nil {
			t.Errorf("printBackupInfo(json): %v", err)
		}
	})

	var decoded map[string]interface{}
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("decode json output: %v", err)
	}
}

// ---------------------------------------------------------------------------
// printRestoreResult
// ---------------------------------------------------------------------------

func TestPrintRestoreResult_Table_NoErrors(t *testing.T) {
	result := &transport.RestoreResult{
		BackupID:       "bk-1",
		ShardsRestored: 3,
		Duration:       2 * time.Second,
	}

	out := saveOutput("table", func() {
		if err := printRestoreResult(result); err != nil {
			t.Errorf("printRestoreResult: %v", err)
		}
	})

	if !strings.Contains(out, "bk-1") {
		t.Errorf("expected backup ID in output, got: %q", out)
	}
}

func TestPrintRestoreResult_Table_WithErrors(t *testing.T) {
	result := &transport.RestoreResult{
		BackupID:       "bk-2",
		ShardsRestored: 2,
		Errors: []transport.ShardError{
			{ShardID: 1, Message: "checksum mismatch"},
		},
	}

	out := saveOutput("table", func() {
		if err := printRestoreResult(result); err != nil {
			t.Errorf("printRestoreResult: %v", err)
		}
	})

	if !strings.Contains(out, "checksum mismatch") {
		t.Errorf("expected shard error in output, got: %q", out)
	}
}

func TestPrintRestoreResult_JSON(t *testing.T) {
	result := &transport.RestoreResult{BackupID: "bk-3"}
	out := saveOutput("json", func() {
		if err := printRestoreResult(result); err != nil {
			t.Errorf("printRestoreResult(json): %v", err)
		}
	})
	var decoded map[string]interface{}
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("decode json output: %v", err)
	}
}

// ---------------------------------------------------------------------------
// printVerifyResult
// ---------------------------------------------------------------------------

func TestPrintVerifyResult_Table_Valid(t *testing.T) {
	result := &transport.VerifyResult{
		Valid:            true,
		ExpectedChecksum: "abc123",
		ActualChecksum:   "abc123",
	}

	out := saveOutput("table", func() {
		if err := printVerifyResult(result); err != nil {
			t.Errorf("printVerifyResult: %v", err)
		}
	})

	if !strings.Contains(out, "abc123") {
		t.Errorf("expected checksum in output, got: %q", out)
	}
}

func TestPrintVerifyResult_Table_WithErrors(t *testing.T) {
	result := &transport.VerifyResult{
		Valid:  false,
		Errors: []string{"shard 2: corrupt data"},
	}

	out := saveOutput("table", func() {
		if err := printVerifyResult(result); err != nil {
			t.Errorf("printVerifyResult: %v", err)
		}
	})

	if !strings.Contains(out, "shard 2") {
		t.Errorf("expected shard error in output, got: %q", out)
	}
}

func TestPrintVerifyResult_JSON(t *testing.T) {
	result := &transport.VerifyResult{Valid: true}
	out := saveOutput("json", func() {
		if err := printVerifyResult(result); err != nil {
			t.Errorf("printVerifyResult(json): %v", err)
		}
	})
	var decoded map[string]interface{}
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("decode json output: %v", err)
	}
}

// ---------------------------------------------------------------------------
// printRebalancePlan — yaml branch and with moves
// ---------------------------------------------------------------------------

func TestPrintRebalancePlan_YAML(t *testing.T) {
	plan := &transport.RebalancePlan{
		CurrentImbalance: 0.25,
	}
	out := saveOutput("yaml", func() {
		if err := printRebalancePlan(plan); err != nil {
			t.Errorf("printRebalancePlan(yaml): %v", err)
		}
	})
	if len(out) == 0 {
		t.Error("expected non-empty yaml output")
	}
}

func TestPrintRebalancePlan_Table_WithMoves(t *testing.T) {
	plan := &transport.RebalancePlan{
		Moves: []transport.RebalanceMove{
			{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 1024},
		},
	}
	out := saveOutput("table", func() {
		if err := printRebalancePlan(plan); err != nil {
			t.Errorf("printRebalancePlan(table): %v", err)
		}
	})
	if !strings.Contains(out, "n1") {
		t.Errorf("expected from-node in output, got: %q", out)
	}
}

func TestPrintRebalanceResult_Table_NoMoves(t *testing.T) {
	result := &transport.RebalanceResult{
		MovesCompleted: 5,
		MovesFailed:    0,
	}
	out := saveOutput("table", func() {
		if err := printRebalanceResult(result); err != nil {
			t.Errorf("printRebalanceResult: %v", err)
		}
	})
	if !strings.Contains(out, "5") {
		t.Errorf("expected move count in output, got: %q", out)
	}
}

func TestPrintRebalanceResult_Table_ListsFailures(t *testing.T) {
	result := &transport.RebalanceResult{
		MovesFailed: 1,
		Failures: []transport.RebalanceMoveFailure{{
			ShardID: 42, FromNode: "node-a:9100", ToNode: "node-c:9100", Step: "add-observer", Error: "admission refused",
		}},
	}
	out := saveOutput("table", func() {
		if err := printRebalanceResult(result); err != nil {
			t.Errorf("printRebalanceResult: %v", err)
		}
	})
	want := "Failed:         shard 42 node-a:9100 -> node-c:9100 step=add-observer: admission refused"
	if !strings.Contains(out, want) {
		t.Errorf("expected failure line %q in output, got: %q", want, out)
	}
}

func TestPrintRebalanceResult_JSON(t *testing.T) {
	result := &transport.RebalanceResult{MovesCompleted: 3}
	out := saveOutput("json", func() {
		if err := printRebalanceResult(result); err != nil {
			t.Errorf("printRebalanceResult(json): %v", err)
		}
	})
	var decoded map[string]interface{}
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("decode json: %v", err)
	}
}

func TestPrintRebalanceResult_JSON_CarriesFailures(t *testing.T) {
	result := &transport.RebalanceResult{
		MovesFailed: 1,
		Failures:    []transport.RebalanceMoveFailure{{ShardID: 42, Step: "remove-node", Error: "boom"}},
	}
	out := saveOutput("json", func() {
		if err := printRebalanceResult(result); err != nil {
			t.Errorf("printRebalanceResult(json): %v", err)
		}
	})
	var decoded transport.RebalanceResult
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if len(decoded.Failures) != 1 || decoded.Failures[0] != result.Failures[0] {
		t.Fatalf("failures = %+v, want %+v", decoded.Failures, result.Failures)
	}
}

func TestPrintRebalanceResult_YAML(t *testing.T) {
	result := &transport.RebalanceResult{MovesFailed: 1}
	out := saveOutput("yaml", func() {
		if err := printRebalanceResult(result); err != nil {
			t.Errorf("printRebalanceResult(yaml): %v", err)
		}
	})
	if len(out) == 0 {
		t.Error("expected non-empty yaml output")
	}
}

// ---------------------------------------------------------------------------
// printShardStats — yaml branch
// ---------------------------------------------------------------------------

func TestPrintShardStats_YAML(t *testing.T) {
	resp := &transport.ShardStatsResponse{
		ShardID:      1,
		KeyCount:     100,
		ByteCount:    2048,
		LeaderID:     1,
		ReplicaCount: 3,
	}
	out := saveOutput("yaml", func() {
		if err := printShardStats(resp); err != nil {
			t.Errorf("printShardStats(yaml): %v", err)
		}
	})
	if len(out) == 0 {
		t.Error("expected non-empty yaml output")
	}
}
