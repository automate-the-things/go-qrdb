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

//go:build !integration

// kv_consistency_test.go covers the --consistency / --write-mode KV flag
// option builders and their error paths.
package main

import (
	"strings"
	"testing"
)

func TestReadConsistencyOpts(t *testing.T) {
	t.Run("empty yields no option", func(t *testing.T) {
		opts, err := readConsistencyOpts("")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if opts != nil {
			t.Fatalf("expected nil opts for empty level, got %d", len(opts))
		}
	})
	for _, lvl := range []string{"strong", "linearizable", "eventual", "stale"} {
		t.Run("valid "+lvl, func(t *testing.T) {
			opts, err := readConsistencyOpts(lvl)
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", lvl, err)
			}
			if len(opts) != 1 {
				t.Fatalf("expected 1 option for %q, got %d", lvl, len(opts))
			}
		})
	}
	t.Run("invalid errors", func(t *testing.T) {
		if _, err := readConsistencyOpts("bogus"); err == nil {
			t.Fatal("expected error for invalid consistency level")
		}
	})
}

func TestWriteModeOpts(t *testing.T) {
	t.Run("empty yields no option", func(t *testing.T) {
		opts, err := writeModeOpts("")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if opts != nil {
			t.Fatalf("expected nil opts for empty mode, got %d", len(opts))
		}
	})
	for _, m := range []string{"sync", "wal_durable", "batched"} {
		t.Run("valid "+m, func(t *testing.T) {
			opts, err := writeModeOpts(m)
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", m, err)
			}
			if len(opts) != 1 {
				t.Fatalf("expected 1 option for %q, got %d", m, len(opts))
			}
		})
	}
	t.Run("invalid errors", func(t *testing.T) {
		if _, err := writeModeOpts("bogus"); err == nil {
			t.Fatal("expected error for invalid write mode")
		}
	})
}

func TestKVGet_InvalidConsistencyFlag(t *testing.T) {
	mvccSvc := newMockMVCCService()
	opts := newAllServiceOpts(mvccSvc, &mockTransactionService{}, &mockBatchService{}, newMockWatchService(), &mockLeaseService{}, &mockTimeSeriesService{})
	root := newTestRootCmdWithOpts(mvccSvc, newMockAdminService(), opts...)

	_, err := executeCommand(root, "kv", "get", "k", "--consistency", "bogus")
	if err == nil {
		t.Fatal("expected error for invalid --consistency value")
	}
	if !strings.Contains(err.Error(), "consistency") {
		t.Fatalf("expected consistency error, got: %v", err)
	}
}

func TestKVPut_InvalidWriteModeFlag(t *testing.T) {
	mvccSvc := newMockMVCCService()
	opts := newAllServiceOpts(mvccSvc, &mockTransactionService{}, &mockBatchService{}, newMockWatchService(), &mockLeaseService{}, &mockTimeSeriesService{})
	root := newTestRootCmdWithOpts(mvccSvc, newMockAdminService(), opts...)

	_, err := executeCommand(root, "kv", "put", "k", "v", "--write-mode", "bogus")
	if err == nil {
		t.Fatal("expected error for invalid --write-mode value")
	}
}

func TestKVGet_EventualConsistency_Succeeds(t *testing.T) {
	mvccSvc := newMockMVCCService()
	mvccSvc.store["ck"] = []byte("cv")
	opts := newAllServiceOpts(mvccSvc, &mockTransactionService{}, &mockBatchService{}, newMockWatchService(), &mockLeaseService{}, &mockTimeSeriesService{})
	root := newTestRootCmdWithOpts(mvccSvc, newMockAdminService(), opts...)

	out, err := executeCommand(root, "kv", "get", "ck", "--consistency", "eventual")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "cv") {
		t.Fatalf("expected value cv in output, got: %q", out)
	}
}
