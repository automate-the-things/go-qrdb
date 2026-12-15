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

package runmodes

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseClients(t *testing.T) {
	got, err := ParseClients("1, 8,64")
	if err != nil || !reflect.DeepEqual(got, []int{1, 8, 64}) {
		t.Fatalf("ParseClients = %v, %v; want [1 8 64]", got, err)
	}
	for _, bad := range []string{"", "1,0", "4,x", "-2"} {
		if got, err := ParseClients(bad); err == nil {
			t.Fatalf("ParseClients(%q) = %v, want an error", bad, got)
		} else {
			wantStep(t, err, "clients")
		}
	}
}

func TestDefaultConfigAndWorkloadFamilies(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Ops <= 0 || cfg.Keys <= 0 || cfg.VectorDim <= 0 || cfg.RangeWidth <= 0 || cfg.RangeWidth > cfg.Keys {
		t.Fatalf("DefaultConfig %+v: want positive sizes and a range inside the key space", cfg)
	}
	ws, err := Workloads([]string{"kv", " sql ", "vector"})
	if err != nil || len(ws) != 7 {
		t.Fatalf("Workloads = %d, %v; want all seven", len(ws), err)
	}
	if _, err := Workloads([]string{"kv", "graph"}); err == nil || !strings.Contains(err.Error(), "graph") {
		t.Fatalf("unknown family: got %v, want an error naming it", err)
	}
}

func TestNodeDirInUseErrorNamesDir(t *testing.T) {
	err := &NodeDirInUseError{Dir: "/x/node"}
	if !strings.Contains(err.Error(), "/x/node") {
		t.Fatalf("%q does not name the directory", err.Error())
	}
}

func TestPeakRSS(t *testing.T) {
	rss, err := PeakRSS(os.Getpid())
	if err != nil || rss <= 0 {
		t.Fatalf("PeakRSS(self) = %d, %v; want > 0", rss, err)
	}
	if _, err := PeakRSS(-1); err == nil {
		t.Fatal("PeakRSS of no process: want an error")
	} else {
		wantStep(t, err, "read status")
	}
}

func TestDiskBytes(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "a", "b"), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	for path, n := range map[string]int{"top": 3, "a/mid": 5, "a/b/deep": 7} {
		if err := os.WriteFile(filepath.Join(dir, path), bytes.Repeat([]byte("x"), n), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	if got, err := DiskBytes(dir); err != nil || got != 15 {
		t.Fatalf("DiskBytes = %d, %v; want 15", got, err)
	}
	// A data dir that does not exist (yet) holds nothing.
	if got, err := DiskBytes(filepath.Join(dir, "absent")); err != nil || got != 0 {
		t.Fatalf("DiskBytes(absent) = %d, %v; want 0", got, err)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errStub }

func TestReportWriters(t *testing.T) {
	cells := func(scale float64) []Cell {
		return []Cell{
			{Workload: "custom", Clients: 1, OpsPerS: 10 * scale, P50ms: 1, P99ms: 2},
			{Workload: WorkloadKVGet, Clients: 8, OpsPerS: 300 * scale, P50ms: 1, P99ms: 2},
			{Workload: WorkloadKVGet, Clients: 1, OpsPerS: 200 * scale, P50ms: 1, P99ms: 2},
			{Workload: WorkloadKVPut, Clients: 1, OpsPerS: 100 * scale, P50ms: 1, P99ms: 2},
		}
	}
	runs := []Run{
		{Mode: ModeRaft, Cells: cells(1), FirstBootS: 1, WarmStartS: 2, RecoveryS: 3, PeakRSS: 100 << 20, DiskBytes: 70 << 20},
		{Mode: ModeStandalone, Cells: cells(2), FirstBootS: 1, WarmStartS: 2, RecoveryS: 3, PeakRSS: 100 << 20, DiskBytes: 8 << 20},
		{Mode: ModeRaft, Cells: cells(3), FirstBootS: 3, WarmStartS: 4, RecoveryS: 5, PeakRSS: 102 << 20, DiskBytes: 72 << 20},
	}
	rep := BuildReport(map[string]string{"host": "test"}, runs)

	var md bytes.Buffer
	if err := rep.WriteMarkdown(&md); err != nil {
		t.Fatalf("WriteMarkdown: %v", err)
	}
	var rows []string
	for _, line := range strings.Split(md.String(), "\n") {
		if f := strings.Split(line, " | "); len(f) == 6 && (f[2] == ModeStandalone || f[2] == ModeRaft) {
			rows = append(rows, strings.TrimPrefix(f[0], "| ")+"/"+f[1]+"/"+f[2])
		}
	}
	want := []string{
		WorkloadKVPut + "/1/standalone", WorkloadKVPut + "/1/raft",
		WorkloadKVGet + "/1/standalone", WorkloadKVGet + "/1/raft",
		WorkloadKVGet + "/8/standalone", WorkloadKVGet + "/8/raft",
		"custom/1/standalone", "custom/1/raft",
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("cell rows in order %v, want %v\n%s", rows, want, md.String())
	}
	// Raft's two runs: kv-get at 1 client ran 200 and 600 ops/s.
	if !strings.Contains(md.String(), "| "+WorkloadKVGet+" | 1 | raft | 400 (200-600, cv 70.7%) |") {
		t.Fatalf("kv-get raft row missing its mean (min-max, cv):\n%s", md.String())
	}
	if !strings.Contains(md.String(), "| raft | 2.000 (1.000-3.000, cv 70.7%) | 3.000 (2.000-4.000, cv 47.1%) |") {
		t.Fatalf("raft mode row missing boot and warm-restart spread:\n%s", md.String())
	}

	var js bytes.Buffer
	if err := rep.WriteJSON(&js); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	var back Report
	if err := json.Unmarshal(js.Bytes(), &back); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if back.Meta["host"] != "test" || len(back.Runs) != 3 || len(back.Cells) != 8 || len(back.Modes) != 2 {
		t.Fatalf("JSON round trip: meta %v, %d runs, %d cells, %d modes", back.Meta, len(back.Runs), len(back.Cells), len(back.Modes))
	}

	if err := rep.WriteMarkdown(failWriter{}); !errors.Is(err, errStub) {
		t.Fatalf("WriteMarkdown to a failing writer: %v, want its error", err)
	}
	if err := rep.WriteJSON(failWriter{}); !errors.Is(err, errStub) {
		t.Fatalf("WriteJSON to a failing writer: %v, want its error", err)
	}
}
