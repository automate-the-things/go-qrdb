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

//go:build qrdb_ts && !integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// newTSWriteBatchCmd — stdin read and invalid JSON
// ===========================================================================

// capturingTSService keeps the points of the last batch written to it.
type capturingTSService struct {
	mockTimeSeriesService
	got []timeseries.DataPoint
}

func (s *capturingTSService) WriteBatch(_ context.Context, points []timeseries.DataPoint) error {
	s.got = points
	return nil
}

// TestTSWriteBatchCmd_StdinSuccess verifies that --file - reads the points
// from stdin and writes them.
func TestTSWriteBatchCmd_StdinSuccess(t *testing.T) {
	mvccSvc := newMockMVCCService()
	tsSvc := &capturingTSService{}
	opts := newAllServiceOpts(mvccSvc, &mockTransactionService{}, &mockBatchService{}, newMockWatchService(), &mockLeaseService{}, tsSvc)
	root := newTestRootCmdWithOpts(mvccSvc, newMockAdminService(), opts...)

	points := []transport.TSDataPoint{
		{Metric: "cpu", Value: 1.5, TimestampNs: 1000},
	}
	data, _ := json.Marshal(points)

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	oldStdin := os.Stdin
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		_ = r.Close()
	})

	if _, writeErr := w.Write(data); writeErr != nil {
		t.Fatalf("write to pipe: %v", writeErr)
	}
	_ = w.Close()

	out, cmdErr := executeCommand(root, "ts", "write-batch", "--file", "-")
	if cmdErr != nil {
		t.Fatalf("expected no error from stdin ts write-batch, got: %v\noutput: %s", cmdErr, out)
	}
	if len(tsSvc.got) != 1 || tsSvc.got[0].Metric != "cpu" || tsSvc.got[0].Value != 1.5 || tsSvc.got[0].Timestamp.UnixNano() != 1000 {
		t.Fatalf("written points = %+v, want the point read from stdin", tsSvc.got)
	}
}

// TestTSWriteBatchCmd_InvalidJSON verifies that malformed JSON in a file
// returns an error.
func TestTSWriteBatchCmd_InvalidJSON(t *testing.T) {
	mvccSvc := newMockMVCCService()
	tsSvc := &mockTimeSeriesService{}
	opts := newAllServiceOpts(mvccSvc, &mockTransactionService{}, &mockBatchService{}, newMockWatchService(), &mockLeaseService{}, tsSvc)
	root := newTestRootCmdWithOpts(mvccSvc, newMockAdminService(), opts...)

	tmpFile := filepath.Join(t.TempDir(), "ts-batch.json")
	if err := os.WriteFile(tmpFile, []byte("{bad json!!"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, cmdErr := executeCommand(root, "ts", "write-batch", "--file", tmpFile)
	var syntaxErr *json.SyntaxError
	if !errors.As(cmdErr, &syntaxErr) {
		t.Fatalf("expected a JSON syntax error, got %T: %v", cmdErr, cmdErr)
	}
}
