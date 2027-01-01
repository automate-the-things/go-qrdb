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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// TestGenerateMarkdownReportNamesStateMachineFlag writes a report of one QRDB and one
// TiKV system and checks that its "Fair Comparison" section names the state machine by
// the flag qrdbd takes, so that a reader can start the node that was measured.
func TestGenerateMarkdownReportNamesStateMachineFlag(t *testing.T) {
	systems := []string{"qrdb-pebble-h2", "tikv"}
	suites := make([]*perfresult.BenchmarkSuite, 0, len(systems))
	for _, system := range systems {
		suite := perfresult.NewBenchmarkSuite(system, "test")
		latency := perfresult.NewLatencyRecorder(1)
		suite.AddResult("kv_put_seq", 100, time.Second, latency)
		suites = append(suites, suite)
	}

	// The directory does not exist yet: the report creates it.
	reportPath := filepath.Join(t.TempDir(), "reports", "kv.md")
	if err := generateMarkdownReport(suites, systems, "", reportPath); err != nil {
		t.Fatalf("generateMarkdownReport: %v", err)
	}
	report, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read the report: %v", err)
	}

	_, section, found := strings.Cut(string(report), "### Fair Comparison\n")
	if !found {
		t.Fatalf("the report has no \"Fair Comparison\" section:\n%s", report)
	}
	section, _, _ = strings.Cut(section, "\n### ")

	const want = "`--raft-sm-type pebble`"
	if !strings.Contains(section, want) {
		t.Errorf("the \"Fair Comparison\" section does not name %s:\n%s", want, section)
	}
}
