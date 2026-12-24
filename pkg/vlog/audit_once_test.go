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

package vlog

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestAppendAuditOnce_AppliesOncePerKey proves a key appends one event to the
// tenant's audit instance whether the repeat arrives in the same Update (read
// from the staged records) or in a later one (read from storage), and that a
// different key appends again.
func TestAppendAuditOnce_AppliesOncePerKey(t *testing.T) {
	stg := memory.NewStorage()
	c := NewChain()
	b := &batch{}
	c.BeginUpdate()

	seq, appended, err := c.AppendAuditOnce(stg, b, auditTenant, "k1", linked(0))
	if err != nil || !appended || seq != 1 {
		t.Fatalf("first AppendAuditOnce = %d, %v, %v; want 1, true", seq, appended, err)
	}
	// Nothing is committed yet: the repeat sees the marker staged in this
	// Update, not in storage.
	if have, _ := stg.Get(onceKey(auditID, "k1")); len(have) != 0 {
		t.Fatal("once-marker reached storage before the batch committed")
	}
	seq, appended, err = c.AppendAuditOnce(stg, b, auditTenant, "k1", linked(1))
	if err != nil || appended || seq != 0 {
		t.Fatalf("staged repeat = %d, %v, %v; want 0, false", seq, appended, err)
	}
	b.commit(t, stg)

	// A later Update reads the committed marker.
	c.BeginUpdate()
	seq, appended, err = c.AppendAuditOnce(stg, b, auditTenant, "k1", linked(1))
	if err != nil || appended || seq != 0 {
		t.Fatalf("committed repeat = %d, %v, %v; want 0, false", seq, appended, err)
	}
	seq, appended, err = c.AppendAuditOnce(stg, b, auditTenant, "k2", linked(1))
	if err != nil || !appended || seq != 2 {
		t.Fatalf("other key = %d, %v, %v; want 2, true", seq, appended, err)
	}
	b.commit(t, stg)

	head, err := ReadHead(stg, auditID)
	if err != nil || head.Size != 2 {
		t.Fatalf("ReadHead = %+v, %v; want the two keyed events", head, err)
	}
	if got := countPrefix(t, stg, string(onceKey(auditID, ""))); got != 2 {
		t.Fatalf("once-markers = %d, want 2", got)
	}
}

// TestAppendAuditOnce_Refusals proves each failure appends nothing and
// records no marker.
func TestAppendAuditOnce_Refusals(t *testing.T) {
	t.Run("invalid tenant", func(t *testing.T) {
		stg := memory.NewStorage()
		c := NewChain()
		_, appended, err := c.AppendAuditOnce(stg, stg, "a/b", "k", linked(0))
		var ie *InvalidTenantIDError
		if !errors.As(err, &ie) || appended {
			t.Fatalf("AppendAuditOnce(\"a/b\") = %v, %v; want an InvalidTenantIDError", appended, err)
		}
	})
	t.Run("marker read fails", func(t *testing.T) {
		stg := memory.NewStorage()
		c := NewChain()
		_, appended, err := c.AppendAuditOnce(errReader{err: errStorageFault}, stg, auditTenant, "k", linked(0))
		var re *TableReadError
		if !errors.As(err, &re) || !errors.Is(err, errStorageFault) || appended {
			t.Fatalf("AppendAuditOnce = %v, %v; want a TableReadError", appended, err)
		}
		if countPrefix(t, stg, string(logPrefix(auditID))) != 0 {
			t.Fatal("a refused append wrote the audit instance")
		}
	})
	t.Run("encoder fails", func(t *testing.T) {
		stg := memory.NewStorage()
		c := NewChain()
		boom := errors.New("encode")
		enc := func([32]byte, bool) ([]byte, [32]byte, error) { return nil, [32]byte{}, boom }
		if _, appended, err := c.AppendAuditOnce(stg, stg, auditTenant, "k", enc); !errors.Is(err, boom) || appended {
			t.Fatalf("AppendAuditOnce = %v, %v; want the encoder's error", appended, err)
		}
		if have, _ := stg.Get(onceKey(auditID, "k")); len(have) != 0 {
			t.Fatal("a failed append recorded its once-marker")
		}
	})
	t.Run("marker write fails", func(t *testing.T) {
		stg := memory.NewStorage()
		c := NewChain()
		w := failingWriter{Writer: stg, failSet: onceKey(auditID, "k")}
		_, appended, err := c.AppendAuditOnce(stg, w, auditTenant, "k", linked(0))
		var we *TableWriteError
		if !errors.As(err, &we) || !errors.Is(err, errStorageFault) || appended {
			t.Fatalf("AppendAuditOnce = %v, %v; want a TableWriteError", appended, err)
		}
	})
}

// TestOnceKey_UnderTheLogPrefix proves a once-marker lives under its log's
// prefix, so the log's records and its markers share one key space.
func TestOnceKey_UnderTheLogPrefix(t *testing.T) {
	k := onceKey(auditID, "abc")
	if !bytes.HasPrefix(k, logPrefix(auditID)) || !bytes.HasSuffix(k, []byte("o/abc")) {
		t.Fatalf("onceKey = %q", k)
	}
}
