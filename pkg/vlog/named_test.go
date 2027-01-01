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

package vlog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/transparency-dev/merkle/rfc6962"
	"github.com/transparency-dev/merkle/testonly"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// testLog is the log most tests below use.
var testLog = LogID{TenantID: "acme", Database: "ledger", Log: "certs"}

// testDescriptor returns a valid descriptor, allowing ExpireBodies when
// expire is true.
func testDescriptor(expire bool) Descriptor {
	return Descriptor{Origin: "db.example.com/acme/certs", Hash: HashSHA256, VerifierKeys: []string{"key-1"}, AllowExpireBodies: expire}
}

// entry returns the i-th test entry's bytes.
func entry(i int) []byte {
	return []byte("entry-" + strconv.Itoa(i))
}

// entries returns test entries [from, from+n).
func entries(from, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = entry(from + i)
	}
	return out
}

// batchOp is one write a batch has staged.
type batchOp struct {
	key, value []byte
	del        bool
}

// batch is an apply batch the way a state machine stages one: its writes
// reach the storage it commits into only at commit, so a reader of that
// storage does not see them while the Update call that staged them runs.
// It is the case Checkpoint's read-through of staged nodes exists for.
type batch struct {
	ops []batchOp
}

func (b *batch) Set(key, value []byte) error {
	b.ops = append(b.ops, batchOp{key: bytes.Clone(key), value: bytes.Clone(value)})
	return nil
}

func (b *batch) Delete(key []byte) error {
	b.ops = append(b.ops, batchOp{key: bytes.Clone(key), del: true})
	return nil
}

// commit applies b's writes to stg in the order they were staged.
func (b *batch) commit(t *testing.T, stg storage.Storage) {
	t.Helper()
	for _, op := range b.ops {
		var err error
		if op.del {
			err = stg.Delete(op.key)
		} else {
			err = stg.Set(op.key, op.value)
		}
		if err != nil {
			t.Fatalf("commit %q: %v", op.key, err)
		}
	}
	b.ops = nil
}

// dump returns every record in stg, in key order, as one string.
func dump(t *testing.T, stg storage.Reader) string {
	t.Helper()
	var buf bytes.Buffer
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte{0x00}, UpperBound: []byte{0xff}})
	defer func() { _ = it.Close() }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		fmt.Fprintf(&buf, "%q=%x\n", it.Key(), it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatalf("dump: %v", err)
	}
	return buf.String()
}

// mustCreate creates testLog in a fresh Chain over a fresh storage.
func mustCreate(t *testing.T, expire bool) (*Chain, storage.Storage) {
	t.Helper()
	stg := memory.NewStorage()
	c := NewChain()
	if err := c.Create(stg, testLog, testDescriptor(expire)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	return c, stg
}

// mustAppend appends n test entries to testLog, one Append per entry.
func mustAppend(t *testing.T, c *Chain, w Writer, from, n int) {
	t.Helper()
	for i := from; i < from+n; i++ {
		if _, err := c.AppendEntries(w, testLog, [][]byte{entry(i)}); err != nil {
			t.Fatalf("AppendEntries(%d): %v", i, err)
		}
	}
}

// referenceTree returns the merkle library's in-memory reference tree over
// test entries [0, n).
func referenceTree(n int) *testonly.Tree {
	ref := testonly.New(rfc6962.DefaultHasher)
	ref.AppendData(entries(0, n)...)
	return ref
}

func TestLogID_Validate(t *testing.T) {
	for name, tc := range map[string]struct {
		id    LogID
		field string
	}{
		"valid":                  {id: testLog},
		"empty tenant is valid":  {id: LogID{Database: "db", Log: "l"}},
		"slash in tenant":        {id: LogID{TenantID: "acme/evil", Database: "db", Log: "l"}, field: "tenant"},
		"empty database":         {id: LogID{TenantID: "acme", Log: "l"}, field: "database"},
		"slash in database":      {id: LogID{TenantID: "acme", Database: "a/b", Log: "l"}, field: "database"},
		"empty log":              {id: LogID{TenantID: "acme", Database: "db"}, field: "log"},
		"slash in log":           {id: LogID{TenantID: "acme", Database: "db", Log: "x/"}, field: "log"},
		"slash alone as the log": {id: LogID{TenantID: "acme", Database: "db", Log: "/"}, field: "log"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.id.Validate()
			if tc.field == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			var ine *InvalidLogNameError
			if !errors.As(err, &ine) || ine.Field != tc.field {
				t.Fatalf("Validate() = %v, want *InvalidLogNameError for %s", err, tc.field)
			}
		})
	}
}

// TestNamedLog_InvalidNameRefusedEverywhere covers every entry point
// refusing an invalid name before it builds a key.
func TestNamedLog_InvalidNameRefusedEverywhere(t *testing.T) {
	bad := LogID{TenantID: "acme", Database: "ledger", Log: "a/b"}
	c, stg := mustCreate(t, true)
	calls := map[string]func() error{
		"Create":         func() error { return c.Create(stg, bad, testDescriptor(false)) },
		"AppendEntries":  func() error { _, err := c.AppendEntries(stg, bad, entries(0, 1)); return err },
		"Checkpoint":     func() error { return c.Checkpoint(stg, stg, bad, 0, nil, []byte("x")) },
		"ExpireBodies":   func() error { _, err := c.ExpireBodies(stg, bad, 1); return err },
		"ReadHead":       func() error { _, err := ReadHead(stg, bad); return err },
		"ReadCheckpoint": func() error { _, err := ReadCheckpoint(stg, bad, 0); return err },
		"Get":            func() error { _, err := Get(stg, bad, 0, 1); return err },
		"Inclusion":      func() error { _, err := Inclusion(stg, bad, 0, 1); return err },
		"Consistency":    func() error { _, err := Consistency(stg, bad, 0, 1); return err },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var ine *InvalidLogNameError
			if err := call(); !errors.As(err, &ine) {
				t.Fatalf("%s() = %v, want *InvalidLogNameError", name, err)
			}
		})
	}
}

func TestChain_Create_RefusesInvalidDescriptor(t *testing.T) {
	for name, desc := range map[string]Descriptor{
		"empty origin":         {Hash: HashSHA256},
		"newline in origin":    {Origin: "a\nb", Hash: HashSHA256},
		"invalid UTF-8 origin": {Origin: "a\xffb", Hash: HashSHA256},
		"unsupported hash":     {Origin: "o", Hash: "sha512"},
		"missing hash":         {Origin: "o"},
	} {
		t.Run(name, func(t *testing.T) {
			stg := memory.NewStorage()
			c := NewChain()
			var ide *InvalidDescriptorError
			if err := c.Create(stg, testLog, desc); !errors.As(err, &ide) {
				t.Fatalf("Create() = %v, want *InvalidDescriptorError", err)
			}
			if got := dump(t, stg); got != "" {
				t.Fatalf("a refused Create staged records:\n%s", got)
			}
		})
	}
}

// cosignerKey returns an Ed25519 cosigner record named name, held by a party
// of the same name, whose 32-byte key is fill repeated.
func cosignerKey(name string, fill byte) CosignerKey {
	return CosignerKey{Name: name, Type: SignatureEd25519, Party: name, PublicKey: bytes.Repeat([]byte{fill}, 32)}
}

// withParty returns k held by party.
func withParty(k CosignerKey, party string) CosignerKey {
	k.Party = party
	return k
}

// cosignerSet returns n cosigners with distinct names and keys.
func cosignerSet(n int) []CosignerKey {
	set := make([]CosignerKey, n)
	for i := range set {
		set[i] = cosignerKey("witness"+strconv.Itoa(i+1)+".example.com", byte(i+1))
	}
	return set
}

// onePartySet returns n cosigner keys held by one party.
func onePartySet(n int) []CosignerKey {
	set := cosignerSet(n)
	for i := range set {
		set[i].Party = "witness.example.com"
	}
	return set
}

func TestChain_Create_RefusesInvalidCosigners(t *testing.T) {
	w1, w2 := cosignerKey("witness1.example.com", 1), cosignerKey("witness2.example.com", 2)
	for name, tc := range map[string]struct {
		cosigners []CosignerKey
		threshold int
	}{
		"invalid name":             {[]CosignerKey{cosignerKey("bad name", 1)}, 1},
		"empty name":               {[]CosignerKey{cosignerKey("", 1)}, 1},
		"name over 255 bytes":      {[]CosignerKey{cosignerKey(strings.Repeat("w", 256), 1)}, 1},
		"duplicate name":           {[]CosignerKey{w1, cosignerKey(w1.Name, 3)}, 1},
		"short key":                {[]CosignerKey{{Name: "w", Type: SignatureEd25519, Party: "w", PublicKey: make([]byte, 31)}}, 1},
		"no key":                   {[]CosignerKey{{Name: "w", Type: SignatureEd25519, Party: "w"}}, 1},
		"Ed25519 key as ML-DSA-44": {[]CosignerKey{{Name: "w", Type: "ml-dsa-44", Party: "w", PublicKey: make([]byte, 32)}}, 1},
		"ML-DSA-44 key as Ed25519": {[]CosignerKey{{Name: "w", Type: SignatureEd25519, Party: "w", PublicKey: make([]byte, 1312)}}, 1},
		"no party":                 {[]CosignerKey{withParty(w1, "")}, 1},
		"invalid party":            {[]CosignerKey{withParty(w1, "a b")}, 1},
		"threshold above parties":  {[]CosignerKey{withParty(w1, "p"), withParty(w2, "p")}, 2},
		"shared key":               {[]CosignerKey{w1, cosignerKey("witness3.example.com", 1)}, 1},
		"threshold above set":      {[]CosignerKey{w1, w2}, 3},
		"threshold with empty set": {nil, 1},
		"zero threshold":           {[]CosignerKey{w1, w2}, 0},
		"negative threshold":       {[]CosignerKey{w1}, -1},
		// A checkpoint holds 16 signature lines, one of them the log's.
		"threshold above note capacity": {cosignerSet(16), 16},
		"17 cosigners threshold 17":     {cosignerSet(17), 17},
		"one party with 16 keys":        {onePartySet(16), 1},
	} {
		t.Run(name, func(t *testing.T) {
			desc := testDescriptor(false)
			desc.Cosigners, desc.CosignThreshold = tc.cosigners, tc.threshold
			stg := memory.NewStorage()
			var ide *InvalidDescriptorError
			if err := NewChain().Create(stg, testLog, desc); !errors.As(err, &ide) {
				t.Fatalf("Create() = %v, want *InvalidDescriptorError", err)
			}
			if got := dump(t, stg); got != "" {
				t.Fatalf("a refused Create staged records:\n%s", got)
			}
		})
	}
}

// TestDescriptor_CosignerWithNoTypeRefused checks that a cosigner key that
// names no type, or one tlog-cosignature defines no cosignature for, is
// refused, in a descriptor as in its stored form.
func TestDescriptor_CosignerWithNoTypeRefused(t *testing.T) {
	for _, typ := range []SignatureType{"", "ML-DSA-44", SignatureECDSAP256SHA256} {
		desc := testDescriptor(false)
		k := cosignerKey("witness.example.com", 1)
		k.Type = typ
		desc.Cosigners, desc.CosignThreshold = []CosignerKey{k}, 1
		var ide *InvalidDescriptorError
		if err := NewChain().Create(memory.NewStorage(), testLog, desc); !errors.As(err, &ide) || !strings.Contains(ide.Reason, "key type") {
			t.Fatalf("type %q: Create() = %v, want *InvalidDescriptorError for the key type", typ, err)
		}
	}

	stored := []byte(`{"origin":"db.example.com/acme/certs","hash":"sha256","verifier_keys":["key-1"],` +
		`"cosigners":[{"name":"w","party":"w","public_key":"` + strings.Repeat("A", 43) + `="}],"cosign_threshold":1}`)
	var desc Descriptor
	if err := json.Unmarshal(stored, &desc); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	var ide *InvalidDescriptorError
	if err := desc.Validate(); !errors.As(err, &ide) || !strings.Contains(ide.Reason, "key type") {
		t.Fatalf("validate() = %v, want *InvalidDescriptorError for the key type", err)
	}
}

// TestDescriptor_CosignersRoundTrip checks a descriptor stored before the
// cosigner fields existed reads unchanged, one without cosigners stores
// without the fields, and one with them reads back whole.
func TestDescriptor_CosignersRoundTrip(t *testing.T) {
	old := []byte(`{"origin":"db.example.com/acme/certs","hash":"sha256","verifier_keys":["key-1"]}`)
	var got Descriptor
	if err := json.Unmarshal(old, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, testDescriptor(false)) || got.Validate() != nil {
		t.Fatalf("old descriptor = %+v", got)
	}
	again, err := json.Marshal(got)
	if err != nil || !bytes.Equal(again, old) {
		t.Fatalf("old descriptor re-marshals as %s, %v", again, err)
	}

	desc := testDescriptor(false)
	desc.Cosigners = []CosignerKey{
		cosignerKey("witness1.example.com", 1),
		{Name: "witness2.example.com", Type: "ml-dsa-44", Party: "p2.example.com", PublicKey: bytes.Repeat([]byte{2}, 1312)},
	}
	desc.CosignThreshold = 2
	c, stg := NewChain(), memory.NewStorage()
	if err := c.Create(stg, testLog, desc); err != nil {
		t.Fatalf("Create: %v", err)
	}
	read, err := ReadDescriptor(stg, testLog)
	if err != nil {
		t.Fatalf("ReadDescriptor: %v", err)
	}
	if !reflect.DeepEqual(*read, desc) {
		t.Fatalf("ReadDescriptor = %+v, want %+v", *read, desc)
	}
}

// TestChain_Create_AcceptsThresholdAtNoteCapacity: 15 cosigners with
// threshold 15, the most a checkpoint holds beside the log's own signature,
// create the log.
func TestChain_Create_AcceptsThresholdAtNoteCapacity(t *testing.T) {
	desc := testDescriptor(false)
	desc.Cosigners, desc.CosignThreshold = cosignerSet(15), 15
	stg := memory.NewStorage()
	if err := NewChain().Create(stg, testLog, desc); err != nil {
		t.Fatalf("Create: %v", err)
	}
	read, err := ReadDescriptor(stg, testLog)
	if err != nil {
		t.Fatalf("ReadDescriptor: %v", err)
	}
	if !reflect.DeepEqual(*read, desc) {
		t.Fatalf("ReadDescriptor = %+v, want %+v", *read, desc)
	}
}

func TestChain_Create_StagesDescriptorAndEmptyHead(t *testing.T) {
	_, stg := mustCreate(t, false)
	head, err := ReadHead(stg, testLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	if head.Size != 0 || !bytes.Equal(head.Root, rfc6962.DefaultHasher.EmptyRoot()) || head.Checkpoint != nil {
		t.Fatalf("head of a new log = %+v, want size 0, the empty root and no checkpoint", head)
	}
	raw, err := stg.Get(descriptorKey(testLog))
	if err != nil || !bytes.Contains(raw, []byte(`"origin":"db.example.com/acme/certs"`)) {
		t.Fatalf("descriptor record = %q, %v", raw, err)
	}
}

func TestChain_Create_RefusesExistingLog(t *testing.T) {
	c, stg := mustCreate(t, false)
	var lee *LogExistsError
	if err := c.Create(stg, testLog, testDescriptor(true)); !errors.As(err, &lee) || lee.ID != testLog {
		t.Fatalf("second Create() = %v, want *LogExistsError", err)
	}
}

func TestChain_Create_TableWriteFault(t *testing.T) {
	for name, failSet := range map[string][]byte{
		"descriptor": descriptorKey(testLog),
		"head":       logHeadKey(testLog),
	} {
		t.Run(name, func(t *testing.T) {
			c := NewChain()
			w := failingWriter{Writer: memory.NewStorage(), failSet: failSet}
			var twe *TableWriteError
			if err := c.Create(w, testLog, testDescriptor(false)); !errors.As(err, &twe) {
				t.Fatalf("Create() = %v, want *TableWriteError", err)
			}
			if _, err := c.AppendEntries(memory.NewStorage(), testLog, entries(0, 1)); err == nil {
				t.Fatal("a log whose Create failed accepted an append")
			}
		})
	}
}

func TestChain_AppendEntries_RefusesBadBatch(t *testing.T) {
	c, stg := mustCreate(t, false)
	for name, batch := range map[string][][]byte{
		"empty":    nil,
		"too many": make([][]byte, MaxAppendPerCommand+1),
	} {
		t.Run(name, func(t *testing.T) {
			var abe *AppendBatchError
			if _, err := c.AppendEntries(stg, testLog, batch); !errors.As(err, &abe) || abe.Count != len(batch) {
				t.Fatalf("AppendEntries() = %v, want *AppendBatchError", err)
			}
		})
	}
}

func TestChain_AppendEntries_RefusesMissingLog(t *testing.T) {
	c := NewChain()
	var lnf *LogNotFoundError
	if _, err := c.AppendEntries(memory.NewStorage(), testLog, entries(0, 1)); !errors.As(err, &lnf) {
		t.Fatalf("AppendEntries() = %v, want *LogNotFoundError", err)
	}
}

func TestChain_AppendEntries_AssignsIndicesAndMatchesReference(t *testing.T) {
	c, stg := mustCreate(t, false)
	for _, n := range []int{1, 3, 4, 9} {
		head, _ := ReadHead(stg, testLog)
		first, err := c.AppendEntries(stg, testLog, entries(int(head.Size), n))
		if err != nil {
			t.Fatalf("AppendEntries(%d): %v", n, err)
		}
		if first != head.Size {
			t.Fatalf("first index = %d, want %d", first, head.Size)
		}
	}
	head, err := ReadHead(stg, testLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	ref := referenceTree(17)
	if head.Size != 17 || !bytes.Equal(head.Root, ref.Hash()) {
		t.Fatalf("head = size %d root %x, want 17 and %x", head.Size, head.Root, ref.Hash())
	}
}

// TestChain_AppendEntries_KnownAnswers checks the tree against the merkle
// library's RFC 6962 known-answer vectors, root by root.
func TestChain_AppendEntries_KnownAnswers(t *testing.T) {
	c, stg := mustCreate(t, false)
	// roots[size] is the root of the tree over the first size leaves.
	roots := testonly.RootHashes()
	if head, err := ReadHead(stg, testLog); err != nil || !bytes.Equal(head.Root, roots[0]) {
		t.Fatalf("empty root = %v, %v, want %x", head, err, roots[0])
	}
	for i, leaf := range testonly.LeafInputs() {
		if _, err := c.AppendEntries(stg, testLog, [][]byte{leaf}); err != nil {
			t.Fatalf("AppendEntries(%d): %v", i, err)
		}
		head, err := ReadHead(stg, testLog)
		if err != nil {
			t.Fatalf("ReadHead: %v", err)
		}
		if !bytes.Equal(head.Root, roots[i+1]) {
			t.Fatalf("root at size %d = %x, want %x", i+1, head.Root, roots[i+1])
		}
	}
}

// TestChain_AppendEntries_TableWriteFault covers every staging write of an
// append: a fault is a *TableWriteError and the in-memory head does not
// move, so the next append re-assigns the same index.
func TestChain_AppendEntries_TableWriteFault(t *testing.T) {
	for name, failSet := range map[string][]byte{
		"entry":     entryPrefix(testLog),
		"leaf node": append(logPrefix(testLog), 'n', '/', 0),
		"head":      logHeadKey(testLog),
	} {
		t.Run(name, func(t *testing.T) {
			c, stg := mustCreate(t, false)
			mustAppend(t, c, stg, 0, 3)
			var twe *TableWriteError
			if _, err := c.AppendEntries(failingWriter{Writer: stg, failSet: failSet}, testLog, entries(3, 1)); !errors.As(err, &twe) || !errors.Is(err, errStorageFault) {
				t.Fatalf("AppendEntries() = %v, want *TableWriteError wrapping the fault", err)
			}
			if first, err := c.AppendEntries(stg, testLog, entries(3, 1)); err != nil || first != 3 {
				t.Fatalf("append after the fault = %d, %v, want index 3", first, err)
			}
		})
	}
}

// TestChain_AppendEntries_InteriorNodeWriteFault covers a fault on a node
// above the leaf, which the visitor reports after the leaf succeeded.
func TestChain_AppendEntries_InteriorNodeWriteFault(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 1)
	w := failingWriter{Writer: stg, failSet: append(logPrefix(testLog), 'n', '/', 1)}
	var twe *TableWriteError
	if _, err := c.AppendEntries(w, testLog, entries(1, 1)); !errors.As(err, &twe) {
		t.Fatalf("AppendEntries() = %v, want *TableWriteError", err)
	}
}

func TestChain_AppendSealed_RootMatchesThePlaintextTree(t *testing.T) {
	plain, pstg := mustCreate(t, false)
	sealed, sstg := mustCreate(t, false)
	es := entries(0, 5)
	if _, err := plain.AppendEntries(pstg, testLog, es); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	leaves := make([]SealedLeaf, len(es))
	for i, e := range es {
		leaves[i] = SealedLeaf{Hash: LeafHash(e), Body: append([]byte("sealed:"), e...)}
	}
	first, err := sealed.AppendSealed(sstg, testLog, leaves)
	if err != nil || first != 0 {
		t.Fatalf("AppendSealed() = %d, %v, want 0", first, err)
	}
	ph, err := ReadHead(pstg, testLog)
	if err != nil {
		t.Fatalf("ReadHead(plain): %v", err)
	}
	sh, err := ReadHead(sstg, testLog)
	if err != nil {
		t.Fatalf("ReadHead(sealed): %v", err)
	}
	if ph.Size != sh.Size || !bytes.Equal(ph.Root, sh.Root) {
		t.Fatalf("sealed head = %d/%x, want %d/%x", sh.Size, sh.Root, ph.Size, ph.Root)
	}
	for i, l := range leaves {
		got, err := sstg.Get(entryKey(testLog, uint64(i)))
		if err != nil || !bytes.Equal(got, l.Body) {
			t.Fatalf("stored body %d = %q, %v, want the opaque body", i, got, err)
		}
	}
	var abe *AppendBatchError
	if _, err := sealed.AppendSealed(sstg, testLog, nil); !errors.As(err, &abe) {
		t.Fatalf("AppendSealed(empty) = %v, want *AppendBatchError", err)
	}
	var lhe *LeafHashError
	if _, err := sealed.AppendSealed(sstg, testLog, []SealedLeaf{{Hash: make([]byte, 31), Body: []byte("x")}}); !errors.As(err, &lhe) {
		t.Fatalf("AppendSealed(31-byte hash) = %v, want *LeafHashError", err)
	}
	if h, _ := ReadHead(sstg, testLog); h.Size != 5 {
		t.Fatalf("size after the refusal = %d, want 5", h.Size)
	}
}

// namedOp is one command of the determinism scenario below, applied to c
// with r as the storage the Update call reads and w as its batch.
type namedOp func(c *Chain, r storage.Reader, w Writer) (string, error)

// namedScenario is a mix of every named-log mutation, including a
// checkpoint at a size whose nodes were staged by earlier commands, and an
// ExpireBodies that deletes entries appended earlier.
func namedScenario() []namedOp {
	ref := referenceTree(40)
	other := LogID{TenantID: "acme", Database: "ledger", Log: "other"}
	appendOp := func(id LogID, from, n int) namedOp {
		return func(c *Chain, _ storage.Reader, w Writer) (string, error) {
			first, err := c.AppendEntries(w, id, entries(from, n))
			return strconv.FormatUint(first, 10), err
		}
	}
	checkpointOp := func(size uint64) namedOp {
		return func(c *Chain, r storage.Reader, w Writer) (string, error) {
			return "", c.Checkpoint(r, w, testLog, size, ref.HashAt(size), []byte("signed@"+strconv.FormatUint(size, 10)))
		}
	}
	return []namedOp{
		func(c *Chain, _ storage.Reader, w Writer) (string, error) {
			return "", c.Create(w, testLog, testDescriptor(true))
		},
		func(c *Chain, _ storage.Reader, w Writer) (string, error) {
			return "", c.Create(w, other, testDescriptor(false))
		},
		appendOp(testLog, 0, 5),
		appendOp(other, 0, 2),
		appendOp(testLog, 5, 1),
		checkpointOp(3),
		appendOp(testLog, 6, 11),
		checkpointOp(17),
		func(c *Chain, _ storage.Reader, w Writer) (string, error) {
			n, err := c.ExpireBodies(w, testLog, 4)
			return strconv.Itoa(n), err
		},
		appendOp(testLog, 17, 23),
		checkpointOp(9),
		appendOp(other, 2, 3),
	}
}

// runScenario applies ops to a fresh Chain, committing a batch every
// perCall commands, and returns the storage and every command's result.
func runScenario(t *testing.T, ops []namedOp, perCall int) (storage.Storage, []string) {
	t.Helper()
	stg := memory.NewStorage()
	c := NewChain()
	if err := c.Restore(stg); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	b := &batch{}
	results := make([]string, 0, len(ops))
	for i, op := range ops {
		if i%perCall == 0 {
			c.BeginUpdate()
		}
		res, err := op(c, stg, b)
		if err != nil {
			t.Fatalf("op %d: %v", i, err)
		}
		results = append(results, res)
		if (i+1)%perCall == 0 || i == len(ops)-1 {
			b.commit(t, stg)
		}
	}
	return stg, results
}

// TestNamedLog_DeterministicAcrossUpdatePacking is the audit chain's
// determinism test over named logs and the tree: the same committed
// commands applied one per Update call, several per call, and all in one
// call -- where no command's reads see an earlier command's writes -- leave
// byte-identical tables and answer identically.
func TestNamedLog_DeterministicAcrossUpdatePacking(t *testing.T) {
	ops := namedScenario()
	wantStg, wantRes := runScenario(t, ops, 1)
	want := dump(t, wantStg)
	for _, perCall := range []int{2, 5, len(ops)} {
		t.Run(strconv.Itoa(perCall)+" per call", func(t *testing.T) {
			stg, res := runScenario(t, ops, perCall)
			if got := dump(t, stg); got != want {
				t.Fatalf("table differs from one-per-call:\n got %s\nwant %s", got, want)
			}
			if fmt.Sprint(res) != fmt.Sprint(wantRes) {
				t.Fatalf("results = %v, want %v", res, wantRes)
			}
		})
	}
}

// TestNamedLog_RestoreOnOpen covers a Chain restored from a table another
// Chain wrote: it continues every log exactly where the writer would have.
func TestNamedLog_RestoreOnOpen(t *testing.T) {
	ops := namedScenario()
	full, _ := runScenario(t, ops, 1)

	split := 7
	stg, _ := runScenario(t, ops[:split], 1)
	reopened := NewChain()
	if err := reopened.Restore(stg); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	for i, op := range ops[split:] {
		reopened.BeginUpdate()
		b := &batch{}
		if _, err := op(reopened, stg, b); err != nil {
			t.Fatalf("op %d after restore: %v", split+i, err)
		}
		b.commit(t, stg)
	}
	if got, want := dump(t, stg), dump(t, full); got != want {
		t.Fatalf("restored chain diverged:\n got %s\nwant %s", got, want)
	}
}

// TestNamedLog_RestoreAfterFailedApply covers the resync path: an append
// that fails part-way leaves the batch discarded and the Chain restored from
// the committed table, after which the log continues as if the failed
// command had never been proposed.
func TestNamedLog_RestoreAfterFailedApply(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 5)

	// A batch whose node writes fail part-way through a multi-entry append;
	// the state machine discards it and resyncs.
	c.BeginUpdate()
	failing := failingWriter{Writer: &batch{}, failSet: append(logPrefix(testLog), 'n', '/', 2)}
	if _, err := c.AppendEntries(failing, testLog, entries(5, 3)); err == nil {
		t.Fatal("append through a failing batch succeeded")
	}
	if err := c.Restore(stg); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if len(c.staged) != 0 {
		t.Fatalf("Restore kept %d staged records of the failed call", len(c.staged))
	}
	mustAppend(t, c, stg, 5, 3)

	want, ref := memory.NewStorage(), NewChain()
	if err := ref.Create(want, testLog, testDescriptor(false)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	mustAppend(t, ref, want, 0, 8)
	if got, w := dump(t, stg), dump(t, want); got != w {
		t.Fatalf("table after resync differs from a clean run:\n got %s\nwant %s", got, w)
	}
}

func TestNamedLog_Restore_Faults(t *testing.T) {
	_, good := mustCreate(t, false)
	descRaw, _ := good.Get(descriptorKey(testLog))
	headRaw, _ := good.Get(logHeadKey(testLog))
	for name, records := range map[string]map[string][]byte{
		"key outside any log": {LogTablePrefix + "acme/ledger": {1}},
		"empty database name": {LogTablePrefix + "acme//certs/d": {1}},
		"missing descriptor":  {string(logHeadKey(testLog)): headRaw},
		"malformed descriptor": {
			string(descriptorKey(testLog)): []byte("{"),
			string(logHeadKey(testLog)):    headRaw,
		},
		"missing head":   {string(descriptorKey(testLog)): descRaw},
		"malformed head": {string(descriptorKey(testLog)): descRaw, string(logHeadKey(testLog)): {1, 2}},
	} {
		t.Run(name, func(t *testing.T) {
			stg := memory.NewStorage()
			for k, v := range records {
				if err := stg.Set([]byte(k), v); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}
			var cte *CorruptTableError
			if err := NewChain().Restore(stg); !errors.As(err, &cte) {
				t.Fatalf("Restore() = %v, want *CorruptTableError", err)
			}
		})
	}
}

// getFailReader fails Get for keys with a prefix and iterates normally.
type getFailReader struct {
	storage.Reader
	prefix []byte
}

func (r getFailReader) Get(k []byte) ([]byte, error) {
	if bytes.HasPrefix(k, r.prefix) {
		return nil, errStorageFault
	}
	return r.Reader.Get(k)
}

func TestNamedLog_Restore_ReadFaults(t *testing.T) {
	_, stg := mustCreate(t, false)
	for name, r := range map[string]storage.Reader{
		"descriptor get": getFailReader{Reader: stg, prefix: descriptorKey(testLog)},
		"head get":       getFailReader{Reader: stg, prefix: logHeadKey(testLog)},
		"iterator":       logIterFailReader{Reader: stg},
	} {
		t.Run(name, func(t *testing.T) {
			var tre *TableReadError
			if err := NewChain().Restore(r); !errors.As(err, &tre) || !errors.Is(err, errStorageFault) {
				t.Fatalf("Restore() = %v, want *TableReadError wrapping the fault", err)
			}
		})
	}
}

// logIterFailReader serves the audit table's head scan and fails every
// iterator over the named logs' table.
type logIterFailReader struct {
	storage.Reader
}

func (r logIterFailReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	if bytes.HasPrefix(opts.LowerBound, []byte(LogTablePrefix)) {
		return errIterator{err: errStorageFault}
	}
	return r.Reader.NewIterator(opts)
}

func TestChain_Checkpoint_AcceptsTheRootAtEverySize(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 33)
	ref := referenceTree(33)
	for size := uint64(0); size <= 33; size++ {
		if err := c.Checkpoint(stg, stg, testLog, size, ref.HashAt(size), []byte("cp")); err != nil {
			t.Fatalf("Checkpoint(%d): %v", size, err)
		}
	}
	head, err := ReadHead(stg, testLog)
	if err != nil || head.CheckpointSize != 33 || string(head.Checkpoint) != "cp" {
		t.Fatalf("ReadHead = %+v, %v, want the checkpoint at 33", head, err)
	}
}

// TestChain_Checkpoint_ReadsThroughStagedNodes covers a checkpoint at an
// earlier size in the same Update call as the appends that completed its
// nodes, with a reader that sees none of them.
func TestChain_Checkpoint_ReadsThroughStagedNodes(t *testing.T) {
	committed := memory.NewStorage()
	c := NewChain()
	c.BeginUpdate()
	b := &batch{}
	if err := c.Create(b, testLog, testDescriptor(false)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	mustAppend(t, c, b, 0, 21)
	ref := referenceTree(21)
	if err := c.Checkpoint(committed, b, testLog, 13, ref.HashAt(13), []byte("cp13")); err != nil {
		t.Fatalf("Checkpoint(13) through staged nodes: %v", err)
	}
	var cee *CheckpointExistsError
	if err := c.Checkpoint(committed, b, testLog, 13, ref.HashAt(13), []byte("again")); !errors.As(err, &cee) {
		t.Fatalf("second Checkpoint(13) in the same call = %v, want *CheckpointExistsError", err)
	}
	b.commit(t, committed)

	// After the next BeginUpdate the staged nodes are gone and the reader
	// is the only source; the answer is the same.
	c.BeginUpdate()
	if err := c.Checkpoint(committed, committed, testLog, 7, ref.HashAt(7), []byte("cp7")); err != nil {
		t.Fatalf("Checkpoint(7) from committed nodes: %v", err)
	}
	// With the staged nodes gone and a reader that has none, the nodes are
	// missing, which is a corrupt table, never a silent acceptance.
	c.BeginUpdate()
	var cte *CorruptTableError
	if err := c.Checkpoint(memory.NewStorage(), committed, testLog, 5, ref.HashAt(5), []byte("cp5")); !errors.As(err, &cte) {
		t.Fatalf("Checkpoint with no nodes anywhere = %v, want *CorruptTableError", err)
	}
}

func TestChain_Checkpoint_Refusals(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 10)
	ref := referenceTree(10)
	if err := c.Checkpoint(stg, stg, testLog, 4, ref.HashAt(4), []byte("cp")); err != nil {
		t.Fatalf("Checkpoint(4): %v", err)
	}
	missing := LogID{TenantID: "acme", Database: "ledger", Log: "missing"}
	for name, tc := range map[string]struct {
		id     LogID
		size   uint64
		root   []byte
		signed []byte
		target any
	}{
		"size past the head":     {id: testLog, size: 11, root: ref.Hash(), signed: []byte("x"), target: new(*SizeOutOfRangeError)},
		"wrong root":             {id: testLog, size: 6, root: ref.HashAt(5), signed: []byte("x"), target: new(*CheckpointRootMismatchError)},
		"wrong root at the head": {id: testLog, size: 10, root: ref.HashAt(9), signed: []byte("x"), target: new(*CheckpointRootMismatchError)},
		"size already has one":   {id: testLog, size: 4, root: ref.HashAt(4), signed: []byte("x"), target: new(*CheckpointExistsError)},
		"empty signed bytes":     {id: testLog, size: 5, root: ref.HashAt(5), target: new(*EmptyCheckpointError)},
		"missing log":            {id: missing, size: 0, root: nil, signed: []byte("x"), target: new(*LogNotFoundError)},
	} {
		t.Run(name, func(t *testing.T) {
			before := dump(t, stg)
			err := c.Checkpoint(stg, stg, tc.id, tc.size, tc.root, tc.signed)
			if err == nil || !errors.As(err, tc.target) {
				t.Fatalf("Checkpoint() = %v, want %T", err, tc.target)
			}
			if after := dump(t, stg); after != before {
				t.Fatal("a refused checkpoint staged a record")
			}
		})
	}
}

func TestChain_Checkpoint_Faults(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 6)
	ref := referenceTree(6)
	c.BeginUpdate()
	var tre *TableReadError
	if err := c.Checkpoint(getFailReader{Reader: stg, prefix: checkpointPrefix(testLog)}, stg, testLog, 3, ref.HashAt(3), []byte("x")); !errors.As(err, &tre) {
		t.Fatalf("Checkpoint() with a failing existence read = %v, want *TableReadError", err)
	}
	nodes := append(logPrefix(testLog), 'n', '/')
	if err := c.Checkpoint(getFailReader{Reader: stg, prefix: nodes}, stg, testLog, 3, ref.HashAt(3), []byte("x")); !errors.As(err, &tre) {
		t.Fatalf("Checkpoint() with a failing node read = %v, want *TableReadError", err)
	}
	var twe *TableWriteError
	if err := c.Checkpoint(stg, failingWriter{Writer: stg, failSet: checkpointPrefix(testLog)}, testLog, 3, ref.HashAt(3), []byte("x")); !errors.As(err, &twe) {
		t.Fatalf("Checkpoint() with a failing write = %v, want *TableWriteError", err)
	}
	if err := c.Checkpoint(stg, stg, testLog, 3, ref.HashAt(3), []byte("x")); err != nil {
		t.Fatalf("Checkpoint() after the faults: %v", err)
	}
}

// TestChain_ExpireBodies_KeepsProofsValid covers retention: bodies below the
// cutoff are gone and read as expired, every leaf and node hash stays, and
// every inclusion and consistency proof still verifies.
func TestChain_ExpireBodies_KeepsProofsValid(t *testing.T) {
	const n = 70
	c, stg := mustCreate(t, true)
	mustAppend(t, c, stg, 0, n)
	before, err := ReadHead(stg, testLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	expired, err := c.ExpireBodies(stg, testLog, 50)
	if err != nil || expired != 50 {
		t.Fatalf("ExpireBodies = %d, %v, want 50", expired, err)
	}
	after, err := ReadHead(stg, testLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	if after.Size != n || !bytes.Equal(after.Root, before.Root) || after.BodiesFrom != 50 {
		t.Fatalf("head after expiry = %+v, want size %d, the same root and BodiesFrom 50", after, n)
	}
	got, err := Get(stg, testLog, 48, 4)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	want := []Entry{{Index: 48, Expired: true}, {Index: 49, Expired: true}, {Index: 50, Body: entry(50)}, {Index: 51, Body: entry(51)}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("Get across the cutoff = %v, want %v", got, want)
	}
	verifyAllProofs(t, stg, n, referenceTree(n))
}

func TestChain_ExpireBodies_BoundsAndNoOps(t *testing.T) {
	c, stg := mustCreate(t, true)
	mustAppend(t, c, stg, 0, 5)
	for _, tc := range []struct {
		cutoff uint64
		want   int
	}{
		{cutoff: 0, want: 0},
		{cutoff: 2, want: 2},
		{cutoff: 2, want: 0},
		{cutoff: 1, want: 0},
		{cutoff: 99, want: 3}, // clamped to the size: every body may expire.
		{cutoff: 99, want: 0},
	} {
		got, err := c.ExpireBodies(stg, testLog, tc.cutoff)
		if err != nil || got != tc.want {
			t.Fatalf("ExpireBodies(%d) = %d, %v, want %d", tc.cutoff, got, err, tc.want)
		}
	}
	if entries, err := Get(stg, testLog, 0, 0); err != nil || len(entries) != 5 || !entries[4].Expired {
		t.Fatalf("Get after expiring all = %v, %v", entries, err)
	}
}

func TestChain_ExpireBodies_CapsPerCommand(t *testing.T) {
	c, stg := mustCreate(t, true)
	const n = MaxPrunePerCommand + 7
	for from := 0; from < n; from += MaxAppendPerCommand {
		if _, err := c.AppendEntries(stg, testLog, entries(from, min(MaxAppendPerCommand, n-from))); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
	}
	if got, err := c.ExpireBodies(stg, testLog, n); err != nil || got != MaxPrunePerCommand {
		t.Fatalf("first ExpireBodies = %d, %v, want the cap %d", got, err, MaxPrunePerCommand)
	}
	if got, err := c.ExpireBodies(stg, testLog, n); err != nil || got != 7 {
		t.Fatalf("second ExpireBodies = %d, %v, want 7", got, err)
	}
}

// TestChain_DropDatabase_ReclaimsEveryLogOfTheDatabase drops a database
// whose logs need more than one bounded command: every record goes, the logs
// are forgotten, a node restored between two commands finds every remaining
// log whole, another database's log is untouched, and a log created again
// under the dropped name starts empty.
func TestChain_DropDatabase_ReclaimsEveryLogOfTheDatabase(t *testing.T) {
	c, stg := mustCreate(t, true)
	sibling := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "keys"}
	other := LogID{TenantID: testLog.TenantID, Database: "other", Log: testLog.Log}
	for _, id := range []LogID{sibling, other} {
		if err := c.Create(stg, id, testDescriptor(true)); err != nil {
			t.Fatalf("Create %v: %v", id, err)
		}
	}
	const n = MaxPrunePerCommand + 7
	for from := 0; from < n; from += MaxAppendPerCommand {
		if _, err := c.AppendEntries(stg, testLog, entries(from, min(MaxAppendPerCommand, n-from))); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
	}
	for _, id := range []LogID{sibling, other} {
		if _, err := c.AppendEntries(stg, id, entries(0, 3)); err != nil {
			t.Fatalf("AppendEntries %v: %v", id, err)
		}
	}

	first, err := c.DropDatabase(stg, stg, testLog.TenantID, testLog.Database, "")
	if err != nil || first < MaxPrunePerCommand {
		t.Fatalf("first DropDatabase = %d, %v; want at least the cap %d", first, err, MaxPrunePerCommand)
	}
	if err := NewChain().Restore(stg); err != nil {
		t.Fatalf("Restore between two drop commands: %v", err)
	}
	commands := 1
	for {
		got, err := c.DropDatabase(stg, stg, testLog.TenantID, testLog.Database, "")
		if err != nil {
			t.Fatalf("DropDatabase: %v", err)
		}
		if got == 0 {
			break
		}
		if commands++; commands > 10 {
			t.Fatal("DropDatabase did not converge")
		}
	}
	if commands < 2 {
		t.Fatalf("the drop took %d commands; want the bound to split it", commands)
	}

	dbPrefix := []byte(LogTablePrefix + testLog.TenantID + "/" + testLog.Database + "/")
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: dbPrefix, UpperBound: prefixEnd(dbPrefix)})
	if it.SeekToFirst() && it.Valid() {
		t.Errorf("record %q of the dropped database remains", it.Key())
	}
	_ = it.Close()

	restored := NewChain()
	if err := restored.Restore(stg); err != nil {
		t.Fatalf("Restore after the drop: %v", err)
	}
	for _, ch := range []*Chain{c, restored} {
		for _, id := range []LogID{testLog, sibling} {
			if _, err := ch.AppendEntries(stg, id, entries(0, 1)); !errors.As(err, new(*LogNotFoundError)) {
				t.Fatalf("AppendEntries to dropped %v = %v; want LogNotFoundError", id, err)
			}
		}
	}
	if first, err := restored.AppendEntries(stg, other, entries(3, 1)); err != nil || first != 3 {
		t.Fatalf("AppendEntries to the other database's log = %d, %v; want index 3", first, err)
	}
	if err := restored.Create(stg, testLog, testDescriptor(true)); err != nil {
		t.Fatalf("Create again under the dropped name: %v", err)
	}
	if first, err := restored.AppendEntries(stg, testLog, entries(0, 1)); err != nil || first != 0 {
		t.Fatalf("AppendEntries to the recreated log = %d, %v; want index 0", first, err)
	}
}

// TestChain_DropDatabase_EmptyLogsAreBounded: a database of many empty logs
// holds only descriptors and heads; they count against the step's budget, so
// no step deletes more than MaxPrunePerCommand records, and every log a step
// does not finish keeps its descriptor and head together.
func TestChain_DropDatabase_EmptyLogsAreBounded(t *testing.T) {
	c, stg := mustCreate(t, true)
	const n = MaxPrunePerCommand/2 + 1
	for i := range n {
		id := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "empty-" + strconv.Itoa(i)}
		if err := c.Create(stg, id, testDescriptor(true)); err != nil {
			t.Fatalf("Create %v: %v", id, err)
		}
	}
	steps := 0
	for {
		got, err := c.DropDatabase(stg, stg, testLog.TenantID, testLog.Database, "")
		if err != nil {
			t.Fatalf("DropDatabase: %v", err)
		}
		if got > MaxPrunePerCommand {
			t.Fatalf("step %d deleted %d records; want at most %d", steps+1, got, MaxPrunePerCommand)
		}
		if got == 0 {
			break
		}
		if steps++; steps > 10 {
			t.Fatal("DropDatabase did not converge")
		}
		if err := NewChain().Restore(stg); err != nil {
			t.Fatalf("Restore after step %d: %v", steps, err)
		}
		dbPrefix := []byte(LogTablePrefix + testLog.TenantID + "/" + testLog.Database + "/")
		it := stg.NewIterator(&storage.IteratorOptions{LowerBound: dbPrefix, UpperBound: prefixEnd(dbPrefix)})
		var desc, head int
		for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
			id, _, parsed := parseLogPrefix(it.Key())
			if !parsed {
				t.Fatalf("unparsable key %q", it.Key())
			}
			switch {
			case bytes.Equal(it.Key(), descriptorKey(id)):
				desc++
			case bytes.Equal(it.Key(), logHeadKey(id)):
				head++
			}
		}
		_ = it.Close()
		if desc != head {
			t.Fatalf("after step %d: %d descriptors, %d heads; want them together", steps, desc, head)
		}
	}
	if steps < 2 {
		t.Fatalf("the drop took %d steps; want the budget to split it", steps)
	}
	restored := NewChain()
	if err := restored.Restore(stg); err != nil {
		t.Fatalf("Restore after the drop: %v", err)
	}
	for i := range n {
		id := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "empty-" + strconv.Itoa(i)}
		if _, err := restored.AppendEntries(stg, id, entries(0, 1)); !errors.As(err, new(*LogNotFoundError)) {
			t.Fatalf("AppendEntries to dropped %v = %v; want LogNotFoundError", id, err)
		}
	}
}

// tableKeys lists every key of stg under prefix, in order.
func tableKeys(t *testing.T, stg storage.Storage, prefix []byte) []string {
	t.Helper()
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	var keys []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		keys = append(keys, string(it.Key()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	_ = it.Close()
	return keys
}

// dropScenario runs, on a committed log of testLog's database and one of
// another database, the commands Create sibling, AppendEntries to both logs,
// optionally ExpireBodies, then DropDatabase until it reports 0: all in one
// Update when packed, else each in its own. It returns every key left in the
// table, the records the drop reported deleted and, unpacked, the records
// under the database's prefix just before the drop.
func dropScenario(t *testing.T, packed, expire bool) (remaining []string, deleted, before int) {
	t.Helper()
	c, stg := mustCreate(t, true)
	other := LogID{TenantID: testLog.TenantID, Database: "other", Log: testLog.Log}
	if err := c.Create(stg, other, testDescriptor(true)); err != nil {
		t.Fatalf("Create other: %v", err)
	}
	for _, id := range []LogID{testLog, other} {
		if _, err := c.AppendEntries(stg, id, entries(0, 2)); err != nil {
			t.Fatalf("AppendEntries %v: %v", id, err)
		}
	}
	sibling := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "keys"}
	dbPrefix := []byte(LogTablePrefix + testLog.TenantID + "/" + testLog.Database + "/")

	b := &batch{}
	begin := func() {
		if !packed {
			c.BeginUpdate()
			b = &batch{}
		}
	}
	end := func() {
		if !packed {
			b.commit(t, stg)
		}
	}
	c.BeginUpdate()
	begin()
	if err := c.Create(b, sibling, testDescriptor(true)); err != nil {
		t.Fatalf("Create sibling: %v", err)
	}
	end()
	begin()
	if _, err := c.AppendEntries(b, testLog, entries(2, 5)); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	end()
	begin()
	if _, err := c.AppendEntries(b, sibling, entries(0, 3)); err != nil {
		t.Fatalf("AppendEntries sibling: %v", err)
	}
	end()
	if expire {
		begin()
		if got, err := c.ExpireBodies(b, testLog, 4); err != nil || got != 4 {
			t.Fatalf("ExpireBodies = %d, %v; want 4", got, err)
		}
		end()
	}
	if !packed {
		before = len(tableKeys(t, stg, dbPrefix))
	}
	for commands := 0; ; commands++ {
		if commands > 10 {
			t.Fatal("DropDatabase did not converge")
		}
		begin()
		got, err := c.DropDatabase(stg, b, testLog.TenantID, testLog.Database, "")
		end()
		if err != nil {
			t.Fatalf("DropDatabase: %v", err)
		}
		if got == 0 {
			break
		}
		deleted += got
	}
	if packed {
		b.commit(t, stg)
	}

	if left := tableKeys(t, stg, dbPrefix); len(left) != 0 {
		t.Fatalf("records %q of the dropped database remain", left)
	}
	if err := NewChain().Restore(stg); err != nil {
		t.Fatalf("Restore after the drop: %v", err)
	}
	return tableKeys(t, stg, []byte(LogTablePrefix)), deleted, before
}

func TestChain_DropDatabase_PackedBatchMatchesSeparateUpdates(t *testing.T) {
	for _, expire := range []bool{false, true} {
		t.Run("expire="+strconv.FormatBool(expire), func(t *testing.T) {
			packed, packedDeleted, _ := dropScenario(t, true, expire)
			separate, separateDeleted, before := dropScenario(t, false, expire)
			if !slices.Equal(packed, separate) {
				t.Fatalf("packed drop leaves %q; separate Updates leave %q", packed, separate)
			}
			if len(packed) == 0 {
				t.Fatal("the other database's log was reclaimed too")
			}
			if separateDeleted != before {
				t.Fatalf("separate drop reported %d deleted; the database held %d records", separateDeleted, before)
			}
			if packedDeleted != separateDeleted {
				t.Fatalf("packed drop reported %d deleted; separate Updates %d", packedDeleted, separateDeleted)
			}
		})
	}
}

func TestChain_DropDatabase_RefusesAnInvalidName(t *testing.T) {
	c, stg := mustCreate(t, false)
	for _, name := range [][2]string{{"", "ledger"}, {"acme", ""}, {"acme", "a/b"}} {
		if _, err := c.DropDatabase(stg, stg, name[0], name[1], ""); !errors.As(err, new(*InvalidLogNameError)) {
			t.Errorf("DropDatabase(%q, %q) = %v; want InvalidLogNameError", name[0], name[1], err)
		}
	}
}

// TestIncarnationRequest_LegacyLogIsVisible pins that a log created before
// incarnations were recorded (a descriptor without one) belongs to the
// database that holds its name, whatever that database's incarnation: reads
// and lists answer it, while a log of another incarnation stays hidden.
func TestIncarnationRequest_LegacyLogIsVisible(t *testing.T) {
	c, stg := mustCreate(t, true)
	stale := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "stale"}
	desc := testDescriptor(true)
	desc.Incarnation = "inc-old"
	if err := c.Create(stg, stale, desc); err != nil {
		t.Fatalf("Create stale: %v", err)
	}
	if _, err := c.AppendEntries(stg, testLog, entries(0, 2)); err != nil {
		t.Fatalf("AppendEntries to the legacy log: %v", err)
	}
	const live = "inc-new"

	got, err := IncarnationRequest{Request: DescriptorRequest{ID: testLog}, Incarnation: live}.read(stg)
	if err != nil {
		t.Fatalf("read the legacy log's descriptor: %v", err)
	}
	if d, ok := got.(*Descriptor); !ok || d.Incarnation != "" {
		t.Fatalf("legacy descriptor = %#v; want one recording no incarnation", got)
	}
	if _, err := (IncarnationRequest{Request: DescriptorRequest{ID: stale}, Incarnation: live}).read(stg); !errors.As(err, new(*LogNotFoundError)) {
		t.Fatalf("read another incarnation's log = %v; want LogNotFoundError", err)
	}
	listed, err := IncarnationRequest{Request: ListRequest{TenantID: testLog.TenantID, Database: testLog.Database}, Incarnation: live}.read(stg)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	ids, _ := listed.([]LogID)
	if len(ids) != 1 || ids[0] != testLog {
		t.Fatalf("list = %v; want only the legacy log %v", listed, testLog)
	}
	if first, err := c.AppendEntries(stg, testLog, entries(2, 1)); err != nil || first != 2 {
		t.Fatalf("AppendEntries after the reads = %d, %v; want index 2", first, err)
	}
}

func TestIncarnationRequest_StrictRefusesALegacyLog(t *testing.T) {
	c, stg := mustCreate(t, true)
	const live = "inc-live"
	owned := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "owned"}
	desc := testDescriptor(true)
	desc.Incarnation = live
	if err := c.Create(stg, owned, desc); err != nil {
		t.Fatalf("Create owned: %v", err)
	}
	list := ListRequest{TenantID: testLog.TenantID, Database: testLog.Database}
	for _, strict := range []bool{false, true} {
		_, err := IncarnationRequest{Request: DescriptorRequest{ID: testLog}, Incarnation: live, Strict: strict}.read(stg)
		if strict && !errors.As(err, new(*LogNotFoundError)) {
			t.Fatalf("strict read of the legacy log = %v; want LogNotFoundError", err)
		}
		if !strict && err != nil {
			t.Fatalf("read of the legacy log: %v", err)
		}
		got, err := IncarnationRequest{Request: DescriptorRequest{ID: owned}, Incarnation: live, Strict: strict}.read(stg)
		if d, ok := got.(*Descriptor); err != nil || !ok || d.Incarnation != live {
			t.Fatalf("read (strict %v) of the live incarnation's log = %#v, %v; want its descriptor", strict, got, err)
		}
		listed, err := IncarnationRequest{Request: list, Incarnation: live, Strict: strict}.read(stg)
		if err != nil {
			t.Fatalf("list (strict %v): %v", strict, err)
		}
		ids, _ := listed.([]LogID)
		want := 2
		if strict {
			want = 1
		}
		if len(ids) != want || !slices.Contains(ids, owned) || slices.Contains(ids, testLog) == strict {
			t.Fatalf("list (strict %v) = %v; want the owned log%s", strict, ids, map[bool]string{false: " and the legacy log", true: " only"}[strict])
		}
	}
}

// TestChain_DropDatabase_KeepsAnotherIncarnationsLogs pins that a drop
// under one incarnation deletes that incarnation's logs and the legacy logs
// (no incarnation recorded) and keeps every record of another incarnation's
// log, whether the logs are committed or staged in the same Update.
func TestChain_DropDatabase_KeepsAnotherIncarnationsLogs(t *testing.T) {
	const live = "inc-new"
	newLog := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "keys"}
	legacy := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "legacy"}
	staged := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "staged"}
	descOf := func(incarnation string) Descriptor {
		d := testDescriptor(true)
		d.Incarnation = incarnation
		return d
	}
	for _, packed := range []bool{false, true} {
		t.Run(map[bool]string{false: "committed", true: "staged"}[packed], func(t *testing.T) {
			stg := memory.NewStorage()
			c := NewChain()
			for id, inc := range map[LogID]string{testLog: "inc-old", newLog: live, legacy: ""} {
				if err := c.Create(stg, id, descOf(inc)); err != nil {
					t.Fatalf("Create %v: %v", id, err)
				}
				if _, err := c.AppendEntries(stg, id, entries(0, 3)); err != nil {
					t.Fatalf("AppendEntries %v: %v", id, err)
				}
			}
			kept := tableKeys(t, stg, logPrefix(testLog))
			var w Writer = stg
			b := &batch{}
			if packed {
				c.BeginUpdate()
				w = b
				if err := c.Create(b, staged, descOf(live)); err != nil {
					t.Fatalf("Create staged: %v", err)
				}
				if _, err := c.AppendEntries(b, staged, entries(0, 3)); err != nil {
					t.Fatalf("AppendEntries staged: %v", err)
				}
			}
			for commands := 0; ; commands++ {
				if commands > 10 {
					t.Fatal("DropDatabase did not converge")
				}
				got, err := c.DropDatabase(stg, w, testLog.TenantID, testLog.Database, live)
				if err != nil {
					t.Fatalf("DropDatabase: %v", err)
				}
				if got == 0 {
					break
				}
			}
			b.commit(t, stg)
			if got := tableKeys(t, stg, logPrefix(testLog)); !reflect.DeepEqual(got, kept) {
				t.Fatalf("another incarnation's records = %q; want %q", got, kept)
			}
			for _, id := range []LogID{newLog, legacy, staged} {
				if left := tableKeys(t, stg, logPrefix(id)); len(left) != 0 {
					t.Fatalf("records %q of the dropped log %v remain", left, id)
				}
			}
			if got, err := (GetRequest{ID: testLog, From: 0, Limit: 3}).read(stg); err != nil || len(got.([]Entry)) != 3 {
				t.Fatalf("entries of the kept log = %v, %v; want 3", got, err)
			}
		})
	}
}

func TestChain_DropDatabase_Faults(t *testing.T) {
	setup := func(t *testing.T) (*Chain, storage.Storage) {
		t.Helper()
		c, stg := mustCreate(t, true)
		mustAppend(t, c, stg, 0, 3)
		c.BeginUpdate()
		return c, stg
	}
	drop := func(c *Chain, r storage.Reader, w Writer) error {
		_, err := c.DropDatabase(r, w, testLog.TenantID, testLog.Database, "inc-new")
		return err
	}
	t.Run("entry delete", func(t *testing.T) {
		c, stg := setup(t)
		if err := drop(c, stg, failingWriter{Writer: stg, failDelete: entryPrefix(testLog)}); !errors.As(err, new(*TableWriteError)) {
			t.Fatalf("DropDatabase = %v; want TableWriteError", err)
		}
	})
	t.Run("completion delete", func(t *testing.T) {
		c, stg := setup(t)
		if err := drop(c, stg, failingWriter{Writer: stg, failDelete: logHeadKey(testLog)}); !errors.As(err, new(*TableWriteError)) {
			t.Fatalf("DropDatabase = %v; want TableWriteError", err)
		}
	})
	t.Run("malformed descriptor", func(t *testing.T) {
		c, stg := setup(t)
		if err := stg.Set(descriptorKey(testLog), []byte("{")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		if err := drop(c, stg, stg); !errors.As(err, new(*CorruptTableError)) {
			t.Fatalf("DropDatabase = %v; want CorruptTableError", err)
		}
	})
	t.Run("descriptor read", func(t *testing.T) {
		c, stg := setup(t)
		if err := drop(c, getFailReader{Reader: stg, prefix: descriptorKey(testLog)}, stg); !errors.As(err, new(*TableReadError)) {
			t.Fatalf("DropDatabase = %v; want TableReadError", err)
		}
	})
	t.Run("iterator", func(t *testing.T) {
		c, stg := setup(t)
		if err := drop(c, logIterFailReader{Reader: stg}, stg); !errors.As(err, new(*TableReadError)) {
			t.Fatalf("DropDatabase = %v; want TableReadError", err)
		}
	})
}

// TestChain_DropDatabase_SkipsTheAuditInstance pins that dropping the audit
// database keeps the tenant's audit instance and drops its other logs.
func TestChain_DropDatabase_SkipsTheAuditInstance(t *testing.T) {
	stg := memory.NewStorage()
	c := NewChain()
	audit := AuditLogID(testLog.TenantID)
	other := LogID{TenantID: testLog.TenantID, Database: AuditDatabase, Log: "other"}
	for _, id := range []LogID{audit, other} {
		if err := c.Create(stg, id, testDescriptor(true)); err != nil {
			t.Fatalf("Create %v: %v", id, err)
		}
		if _, err := c.AppendEntries(stg, id, entries(0, 2)); err != nil {
			t.Fatalf("AppendEntries %v: %v", id, err)
		}
	}
	kept := tableKeys(t, stg, logPrefix(audit))
	for commands := 0; ; commands++ {
		if commands > 10 {
			t.Fatal("DropDatabase did not converge")
		}
		got, err := c.DropDatabase(stg, stg, testLog.TenantID, AuditDatabase, "")
		if err != nil {
			t.Fatalf("DropDatabase: %v", err)
		}
		if got == 0 {
			break
		}
	}
	if got := tableKeys(t, stg, logPrefix(audit)); len(kept) == 0 || !reflect.DeepEqual(got, kept) {
		t.Fatalf("audit instance records = %q; want %q", got, kept)
	}
	if left := tableKeys(t, stg, logPrefix(other)); len(left) != 0 {
		t.Fatalf("records %q of the dropped log remain", left)
	}
}

// TestIncarnationRequest_HidesAnotherIncarnationOnEveryRead pins that every
// read naming a log answers LogNotFoundError for another incarnation's log
// and answers as the plain read for the log's own incarnation.
func TestIncarnationRequest_HidesAnotherIncarnationOnEveryRead(t *testing.T) {
	stg := memory.NewStorage()
	c := NewChain()
	k := mustKey(t, SignatureEd25519)
	desc := keyedDescriptor(t, k)
	desc.Incarnation = "inc-old"
	if err := c.CreateWithKey(stg, testLog, desc, k); err != nil {
		t.Fatalf("CreateWithKey: %v", err)
	}
	if _, err := c.AppendEntries(stg, testLog, entries(0, 2)); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	reads := map[string]Request{
		"head":        HeadRequest{ID: testLog},
		"get":         GetRequest{ID: testLog, From: 0, Limit: 1},
		"inclusion":   InclusionRequest{ID: testLog, Index: 0, Size: 2},
		"consistency": ConsistencyRequest{ID: testLog, Size1: 1, Size2: 2},
		"checkpoint":  CheckpointRequest{ID: testLog, Size: 2},
		"descriptor":  DescriptorRequest{ID: testLog},
		"key":         KeyRequest{ID: testLog, Version: k.Version},
	}
	for name, req := range reads {
		t.Run(name, func(t *testing.T) {
			if _, err := (IncarnationRequest{Request: req, Incarnation: "inc-new"}).read(stg); !errors.As(err, new(*LogNotFoundError)) {
				t.Fatalf("read under another incarnation = %v; want LogNotFoundError", err)
			}
			if _, err := (IncarnationRequest{Request: req, Incarnation: "inc-old"}).read(stg); err != nil {
				t.Fatalf("read under the log's incarnation: %v", err)
			}
		})
	}
	absent := LogID{TenantID: testLog.TenantID, Database: testLog.Database, Log: "absent"}
	if _, err := (IncarnationRequest{Request: HeadRequest{ID: absent}, Incarnation: "inc-old"}).read(stg); !errors.As(err, new(*LogNotFoundError)) {
		t.Fatalf("read of a missing log = %v; want LogNotFoundError", err)
	}
	// A request naming no log (here a nested IncarnationRequest) passes
	// straight to its own read.
	nested := IncarnationRequest{Request: IncarnationRequest{Request: DescriptorRequest{ID: testLog}, Incarnation: "inc-old"}, Incarnation: "inc-new"}
	if got, err := nested.read(stg); err != nil || got.(*Descriptor).Incarnation != "inc-old" {
		t.Fatalf("nested read = %#v, %v; want the inc-old descriptor", got, err)
	}
	if err := stg.Set(descriptorKey(testLog), []byte("{")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := (IncarnationRequest{Request: ListRequest{TenantID: testLog.TenantID, Database: testLog.Database}, Incarnation: "inc-old"}).read(stg); err == nil {
		t.Fatal("list over a malformed descriptor succeeded")
	}
}

func TestChain_ExpireBodies_Refusals(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 3)
	var ena *ExpireNotAllowedError
	if _, err := c.ExpireBodies(stg, testLog, 2); !errors.As(err, &ena) {
		t.Fatalf("ExpireBodies on a log that does not allow it = %v, want *ExpireNotAllowedError", err)
	}
	var lnf *LogNotFoundError
	if _, err := c.ExpireBodies(stg, LogID{TenantID: "acme", Database: "ledger", Log: "none"}, 2); !errors.As(err, &lnf) {
		t.Fatalf("ExpireBodies on a missing log = %v, want *LogNotFoundError", err)
	}
}

func TestChain_ExpireBodies_TableWriteFault(t *testing.T) {
	for name, fault := range map[string]failingWriter{
		"entry delete": {failDelete: entryPrefix(testLog)},
		"head write":   {failSet: logHeadKey(testLog)},
	} {
		t.Run(name, func(t *testing.T) {
			c, stg := mustCreate(t, true)
			mustAppend(t, c, stg, 0, 4)
			fault.Writer = stg
			var twe *TableWriteError
			if _, err := c.ExpireBodies(fault, testLog, 3); !errors.As(err, &twe) {
				t.Fatalf("ExpireBodies() = %v, want *TableWriteError", err)
			}
			if got, err := c.ExpireBodies(stg, testLog, 3); err != nil || got != 3 {
				t.Fatalf("ExpireBodies after the fault = %d, %v, want 3: the watermark must not have moved", got, err)
			}
		})
	}
}

// TestNamedLog_AuditTableUnchanged covers the audit instance beside named
// logs: one Chain carries both, Restore restores both, and a named log
// writes nothing under the audit table's prefix.
func TestNamedLog_AuditTableUnchanged(t *testing.T) {
	c, stg := mustCreate(t, false)
	mustAppend(t, c, stg, 0, 3)
	if _, err := c.Append(stg, "acme", fixedRecord(0)); err != nil {
		t.Fatalf("audit Append: %v", err)
	}
	reopened := NewChain()
	if err := reopened.Restore(stg); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if seq, _, _ := reopened.Head("acme"); seq != 1 {
		t.Fatalf("audit head after restore = %d, want 1", seq)
	}
	if first, err := reopened.AppendEntries(stg, testLog, entries(3, 1)); err != nil || first != 3 {
		t.Fatalf("named append after restore = %d, %v, want 3", first, err)
	}
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte(TablePrefix), UpperBound: prefixEnd([]byte(TablePrefix))})
	defer func() { _ = it.Close() }()
	count := 0
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		count++
	}
	if count != 2 {
		t.Fatalf("audit table holds %d records, want its head and one event", count)
	}
}
