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
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestAppendAudit_RefusesAnInvalidTenant proves an audit append to a tenant
// id that would escape its key space writes nothing.
func TestAppendAudit_RefusesAnInvalidTenant(t *testing.T) {
	stg := memory.NewStorage()
	var ie *InvalidTenantIDError
	if _, err := NewChain().AppendAudit(stg, "a/b", linked(0)); !errors.As(err, &ie) {
		t.Fatalf("AppendAudit(\"a/b\") = %v, want *InvalidTenantIDError", err)
	}
	if n := countPrefix(t, stg, TablePrefix); n != 0 {
		t.Fatalf("a refused append wrote %d records", n)
	}
}

// TestAppendAudit_StorageFaultsCreatingTheInstance proves a failed write of
// the instance's descriptor or of its first leaf is returned, and the chain
// does not record an instance the storage never took.
func TestAppendAudit_StorageFaultsCreatingTheInstance(t *testing.T) {
	for name, failSet := range map[string][]byte{
		"descriptor": descriptorKey(auditID),
		"leaf":       logHeadKey(auditID),
	} {
		t.Run(name, func(t *testing.T) {
			stg := memory.NewStorage()
			c := NewChain()
			c.BeginUpdate()
			w := failingWriter{Writer: stg, failSet: failSet}
			if _, err := c.AppendAudit(w, auditTenant, linked(0)); !errors.Is(err, errStorageFault) {
				t.Fatalf("AppendAudit = %v, want the storage fault", err)
			}
			if _, ok := c.logs[auditID]; ok {
				t.Fatal("the chain recorded an audit instance the storage refused")
			}
		})
	}
}

// TestAppendSealed_RefusesAShortLeafHash proves a sealed leaf whose hash is
// not a SHA-256 digest is refused, naming the leaf.
func TestAppendSealed_RefusesAShortLeafHash(t *testing.T) {
	stg := memory.NewStorage()
	leaves := []SealedLeaf{{Hash: make([]byte, 32), Body: []byte("a")}, {Hash: []byte{1, 2}, Body: []byte("b")}}
	_, err := NewChain().AppendSealed(stg, testLog, leaves)
	var lhe *LeafHashError
	if !errors.As(err, &lhe) || lhe.Index != 1 || lhe.Len != 2 {
		t.Fatalf("AppendSealed = %v, want *LeafHashError for leaf 1", err)
	}
	if !strings.Contains(err.Error(), "sealed leaf 1 hash is 2 bytes, want 32") {
		t.Fatalf("error = %q", err)
	}
}

// TestStaging_WrapsOnceAndStagesOnlyWhatWasWritten proves a writer already
// staging for the chain is not wrapped again, and a write the storage refuses
// is not staged, so a later read in the Update cannot see it.
func TestStaging_WrapsOnceAndStagesOnlyWhatWasWritten(t *testing.T) {
	stg := memory.NewStorage()
	c := NewChain()
	c.BeginUpdate()
	s := c.staging(stg)
	if again, ok := c.staging(s).(stagingWriter); !ok || again.w != Writer(stg) {
		t.Fatalf("staging(staging(w)) = %#v, want the same staging writer", c.staging(s))
	}

	w := c.staging(failingWriter{Writer: stg, failSet: []byte("refused")})
	if err := w.Set([]byte("refused"), []byte("v")); !errors.Is(err, errStorageFault) {
		t.Fatalf("Set = %v, want the storage fault", err)
	}
	if _, ok := c.staged["refused"]; ok {
		t.Fatal("a refused write was staged")
	}
	if err := w.Set([]byte("kept"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if got, err := c.stagedGet(errReader{err: errStorageFault})([]byte("kept")); err != nil || string(got) != "v" {
		t.Fatalf("staged read = %q, %v; want the staged value without reading storage", got, err)
	}
}

// TestRangeRoot_RefusesHashesThatDoNotFitTheSize proves a head whose stored
// range hashes do not decompose its size is reported corrupt, not rooted.
func TestRangeRoot_RefusesHashesThatDoNotFitTheSize(t *testing.T) {
	var cte *CorruptTableError
	if _, err := rangeRoot(testLog, 3, nil); !errors.As(err, &cte) {
		t.Fatalf("rangeRoot(3, no hashes) = %v, want *CorruptTableError", err)
	}
}

// TestReadHead_RefusesAnInvalidLogID proves ReadHead validates the log id
// before it reads.
func TestReadHead_RefusesAnInvalidLogID(t *testing.T) {
	var ine *InvalidLogNameError
	if _, err := ReadHead(errReader{err: errStorageFault}, LogID{TenantID: "acme"}); !errors.As(err, &ine) {
		t.Fatalf("ReadHead(no database) = %v, want *InvalidLogNameError", err)
	}
}

// TestReadHead_RefusesAMalformedCheckpointKey proves a checkpoint record
// whose key carries no size is reported corrupt, not served as the head's
// checkpoint.
func TestReadHead_RefusesAMalformedCheckpointKey(t *testing.T) {
	stg := memory.NewStorage()
	if err := NewChain().Create(stg, testLog, testDescriptor(false)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := ReadHead(stg, testLog); err != nil {
		t.Fatalf("ReadHead of a new log: %v", err)
	}
	bad := append(checkpointPrefix(testLog), 'x')
	if err := stg.Set(bad, []byte("note")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	var cte *CorruptTableError
	if _, err := ReadHead(stg, testLog); !errors.As(err, &cte) || cte.Key != string(bad) {
		t.Fatalf("ReadHead = %v, want *CorruptTableError on %q", err, bad)
	}
}
