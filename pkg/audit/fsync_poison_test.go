// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// A failed fsync poisons the descriptor (go-qrdb#1972).

package audit

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// poisonHarness is a logger whose writes are recorded and whose syncs fail
// while failSync says so, with the size of the file after its first, healthy
// record.
type poisonHarness struct {
	l        *ChainFileLogger
	path     string
	writes   []string
	failSync func(n int) bool
	syncs    int
	durable  int64
}

func newPoisonHarness(t *testing.T, failSync func(n int) bool) *poisonHarness {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Emit(context.Background(), AuditEvent{Actor: "a", Action: "before"}); err != nil {
		t.Fatalf("healthy emit: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	h := &poisonHarness{l: l, path: path, failSync: failSync, durable: info.Size()}
	l.writeFunc = func(p []byte) (int, error) {
		h.writes = append(h.writes, string(p))
		return l.f.Write(p)
	}
	l.syncFunc = func() error {
		h.syncs++
		if h.failSync(h.syncs) {
			return errors.New("input/output error")
		}
		return l.f.Sync()
	}
	return h
}

// dropUnsynced simulates the kernel dropping the pages a failed fsync could
// not write back: the file loses every byte past the last durable offset.
func (h *poisonHarness) dropUnsynced(t *testing.T) {
	t.Helper()
	if err := os.Truncate(h.path, h.durable); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

// TestChainFileLogger_FsyncFailure_RewritesOnAFreshDescriptor: after an
// fsync fails, the next Emit does not trust the descriptor. It reopens the
// file, rewrites the record whose sync failed and syncs it before appending,
// so a record the kernel dropped is back in the trail and the chain verifies.
func TestChainFileLogger_FsyncFailure_RewritesOnAFreshDescriptor(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n == 1 })
	ctx := context.Background()
	poisoned := h.l.f

	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}
	h.dropUnsynced(t)

	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
		t.Fatalf("emit after the failed fsync: %v", err)
	}
	if h.l.f == poisoned {
		t.Fatal("the emit after a failed fsync kept the poisoned descriptor")
	}
	if len(h.writes) != 3 || h.writes[1] != h.writes[0] || !strings.Contains(h.writes[2], `"after"`) {
		t.Fatalf("writes = %q, want the failed record, its rewrite, then the append", h.writes)
	}
	data, err := os.ReadFile(h.path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	for _, want := range []string{`"before"`, `"during"`, `"after"`} {
		if strings.Count(string(data), want) != 1 {
			t.Errorf("record %s is not in the trail exactly once: %q", want, data)
		}
	}
	if err := h.l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain after the recovery: %v", err)
	}
}

// TestChainFileLogger_FsyncFailure_RecoveryFailureFailsClosed: when the
// recovery cannot sync the rewritten bytes either, Emit returns *WriteError
// without appending, and the logger stays poisoned: the next Emit retries the
// recovery from the same durable base and, once the disk recovers, succeeds.
func TestChainFileLogger_FsyncFailure_RecoveryFailureFailsClosed(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n <= 2 })
	ctx := context.Background()

	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}
	h.dropUnsynced(t)

	err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "refused"})
	var we *WriteError
	if !errors.As(err, &we) {
		t.Fatalf("emit while the recovery fails = %v, want *WriteError", err)
	}
	data, readErr := os.ReadFile(h.path)
	if readErr != nil {
		t.Fatalf("read back: %v", readErr)
	}
	if strings.Contains(string(data), `"refused"`) {
		t.Fatalf("a record was appended to a file whose recovery failed: %q", data)
	}

	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
		t.Fatalf("emit once the disk recovers: %v", err)
	}
	data, readErr = os.ReadFile(h.path)
	if readErr != nil {
		t.Fatalf("read back: %v", readErr)
	}
	for _, want := range []string{`"before"`, `"during"`, `"after"`} {
		if strings.Count(string(data), want) != 1 {
			t.Errorf("record %s is not in the trail exactly once: %q", want, data)
		}
	}
	if err := h.l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain after the recovery: %v", err)
	}
}
