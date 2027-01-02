// SPDX-License-Identifier: AGPL-3.0-or-later OR LicenseRef-Commercial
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
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// cosignedLog is a cosignLog whose stored descriptor configures cosigners
// and which holds a signed checkpoint, note, of 6 entries.
type cosignedLog struct {
	*cosignLog
	note []byte
}

// newCosignedLog returns a cosignedLog whose cosigners are keys, any
// threshold parties of which make a checkpoint cosigned.
func newCosignedLog(t *testing.T, l *cosignLog, threshold int, keys ...CosignerKey) *cosignedLog {
	t.Helper()
	l.desc.Cosigners, l.desc.CosignThreshold = keys, threshold
	l.chain, l.stg = NewChain(), memory.NewStorage()
	if err := l.chain.Create(l.stg, testLog, l.desc); err != nil {
		t.Fatalf("Create: %v", err)
	}
	c := &cosignedLog{cosignLog: l}
	c.note = c.checkpointAt(t, 6)
	return c
}

// checkpointAt grows the log to n entries and stores its checkpoint there.
func (l *cosignedLog) checkpointAt(t *testing.T, n int) []byte {
	t.Helper()
	note, root := l.grow(t, n)
	l.chain.BeginUpdate()
	if err := l.chain.Checkpoint(l.stg, l.stg, testLog, uint64(n), root, note); err != nil {
		t.Fatalf("Checkpoint(%d): %v", n, err)
	}
	return note
}

// add applies one AddCosignatures in an Update of its own.
func (l *cosignedLog) add(note []byte) error {
	l.chain.BeginUpdate()
	return l.chain.AddCosignatures(l.stg, l.stg, testLog, note)
}

// stored returns the log's checkpoint at size as a reader gets it.
func (l *cosignedLog) stored(t *testing.T, size uint64) []byte {
	t.Helper()
	got, err := Read(l.stg, CheckpointRequest{ID: testLog, Size: size})
	if err != nil {
		t.Fatalf("read the checkpoint at %d: %v", size, err)
	}
	return got.([]byte)
}

// assertRefused checks that both the apply and the service's check refuse
// note with an error of type E, and that the stored checkpoint stays as it is.
func assertRefused[E error](t *testing.T, l *cosignedLog, note []byte) E {
	t.Helper()
	before := l.stored(t, 6)
	var applied, merged E
	if err := l.add(note); !errors.As(err, &applied) {
		t.Fatalf("AddCosignatures = %v, want %T", err, applied)
	}
	if _, err := l.desc.MergeCosignatures(before, note); !errors.As(err, &merged) || merged.Error() != applied.Error() {
		t.Fatalf("MergeCosignatures = %v, want %v", err, applied)
	}
	if got := l.stored(t, 6); !bytes.Equal(got, before) {
		t.Fatalf("a refused note changed the stored checkpoint to %q", got)
	}
	return applied
}

// signAt has c cosign the bare note at the time cosignTime plus after.
func signAt(t *testing.T, c *Cosigner, note []byte, after time.Duration) []byte {
	t.Helper()
	out, err := c.Sign(note, nil, cosignTime.Add(after))
	if err != nil {
		t.Fatalf("Sign by %s: %v", c.Name(), err)
	}
	return out
}

func TestAddCosignatures_StoredWithTheCheckpoint(t *testing.T) {
	base := newCosignLog(t)
	c1, k1 := newTestCosigner(t, base, "w1.example.com")
	c2, k2 := newMLDSACosigner(t, base, "w2.example.com")
	l := newCosignedLog(t, base, 2, k1, k2)

	// Two cosigners cosign the bare checkpoint, apart, and both lines land
	// in one apply batch, whose writes a reader does not see yet.
	l.chain.BeginUpdate()
	b := &batch{}
	for _, c := range []*Cosigner{c1, c2} {
		if err := l.chain.AddCosignatures(l.stg, b, testLog, mustCosign(t, c, l.note, nil)); err != nil {
			t.Fatalf("AddCosignatures of %s: %v", c.Name(), err)
		}
	}
	if got := l.stored(t, 6); !bytes.Equal(got, l.note) {
		t.Fatalf("stored before the commit = %q", got)
	}
	b.commit(t, l.stg)

	stored := l.stored(t, 6)
	if !bytes.HasPrefix(stored, l.note) {
		t.Fatalf("stored = %q, want the log's own note first", stored)
	}
	report, err := l.desc.Cosigned(stored)
	if err != nil || !report.Cosigned || len(report.Cosignatures) != 2 {
		t.Fatalf("Cosigned = %+v, %v; want both cosigners", report, err)
	}
	if _, err := l.desc.VerifyCheckpoint(testLog.String(), stored); err != nil {
		t.Fatalf("VerifyCheckpoint of the stored note: %v", err)
	}
	head, err := ReadHead(l.stg, testLog)
	if err != nil || !bytes.Equal(head.Checkpoint, stored) {
		t.Fatalf("head checkpoint = %q, %v; want the cosigned note", head.Checkpoint, err)
	}

	// The note as stored comes back whole: every line is known, none is new.
	if err := l.add(stored); err != nil {
		t.Fatalf("adding the stored note again: %v", err)
	}
	if got := l.stored(t, 6); !bytes.Equal(got, stored) {
		t.Fatalf("adding the stored note again changed it to %q", got)
	}
}

func TestAddCosignatures_OtherTextRefused(t *testing.T) {
	base := newCosignLog(t)
	c, k := newTestCosigner(t, base, "w1.example.com")
	l := newCosignedLog(t, base, 1, k)
	fork := l.sign(t, 6, bytes.Repeat([]byte{7}, 32))
	got := assertRefused[*CheckpointTextMismatchError](t, l, mustCosign(t, c, fork, nil))
	if got.Size != 6 {
		t.Fatalf("size = %d, want 6", got.Size)
	}
}

func TestAddCosignatures_UnknownCosignerRefused(t *testing.T) {
	base := newCosignLog(t)
	c, k := newTestCosigner(t, base, "w1.example.com")
	stranger, _ := newTestCosigner(t, base, "w2.example.com")
	impostor, _ := newTestCosigner(t, base, "w1.example.com")
	l := newCosignedLog(t, base, 1, k)

	for name, note := range map[string][]byte{
		"other name":            mustCosign(t, stranger, l.note, nil),
		"other key, same name":  mustCosign(t, impostor, l.note, nil),
		"beside a cosigner's":   signAt(t, stranger, mustCosign(t, c, l.note, nil), time.Minute),
		"with no log line left": bytes.Replace(mustCosign(t, impostor, l.note, nil), l.note[bytes.Index(l.note, []byte("\n\n"))+2:], nil, 1),
	} {
		t.Run(name, func(t *testing.T) {
			assertRefused[*UnknownCosignerError](t, l, note)
		})
	}
}

func TestAddCosignatures_LaterLineReplacesEarlier(t *testing.T) {
	base := newCosignLog(t)
	c1, k1 := newTestCosigner(t, base, "w1.example.com")
	c2, k2 := newTestCosigner(t, base, "w2.example.com")
	l := newCosignedLog(t, base, 2, k1, k2)
	first, second := signAt(t, c1, l.note, 0), signAt(t, c1, l.note, time.Hour)
	other := signAt(t, c2, l.note, time.Minute)

	want := map[string]uint64{k1.Name: uint64(cosignTime.Unix()) + 3600, k2.Name: uint64(cosignTime.Unix()) + 60}
	// The first line again is a replay: the newer one stays.
	for _, note := range [][]byte{first, other, second, first} {
		if err := l.add(note); err != nil {
			t.Fatalf("AddCosignatures: %v", err)
		}
	}
	stored := l.stored(t, 6)
	report, err := l.desc.Cosigned(stored)
	if err != nil || len(report.Cosignatures) != 2 {
		t.Fatalf("Cosigned = %+v, %v; want one line of each cosigner", report, err)
	}
	for _, s := range report.Cosignatures {
		if s.Timestamp != want[s.Cosigner] {
			t.Errorf("%s signed at %d, want %d", s.Cosigner, s.Timestamp, want[s.Cosigner])
		}
	}
	if n := bytes.Count(stored, []byte(noteSignaturePrefix)); n != 3 {
		t.Fatalf("the stored note has %d lines, want the log's and two cosigners'", n)
	}
}

// readCosignedHead reads l's head as a reader gets it.
func (l *cosignedLog) readCosignedHead(t *testing.T, cosigned bool) *CosignedHead {
	t.Helper()
	got, err := Read(l.stg, CosignedHeadRequest{ID: testLog, Cosigned: cosigned})
	if err != nil {
		t.Fatalf("read the head, cosigned %v: %v", cosigned, err)
	}
	return got.(*CosignedHead)
}

// TestReadCosignedHead_ReportsTheCheckpoint reads the head before and after
// each of two parties signs, and again once a later checkpoint has no line:
// the latest head reports itself, the cosigned one stays where it was met.
func TestReadCosignedHead_ReportsTheCheckpoint(t *testing.T) {
	l := newCosignLog(t)
	w1, k1 := newTestCosigner(t, l, "w1.example.com")
	w2, k2 := newMLDSACosigner(t, l, "w2.example.com")
	c := newCosignedLog(t, l, 2, k1, k2)

	want := func(cosigned bool, size uint64, lines int, met bool) {
		t.Helper()
		h := c.readCosignedHead(t, cosigned)
		if h.CheckpointSize != size || (h.Checkpoint == nil) != (size == 0) {
			t.Fatalf("head, cosigned %v: checkpoint of size %d (%q), want %d", cosigned, h.CheckpointSize, h.Checkpoint, size)
		}
		if h.Report == nil || h.Report.Threshold != 2 || h.Report.Size != size || len(h.Report.Cosignatures) != lines || h.Report.Cosigned != met {
			t.Fatalf("head, cosigned %v: report %+v, want size %d, %d lines, cosigned %v", cosigned, h.Report, size, lines, met)
		}
	}
	want(false, 6, 0, false)
	want(true, 0, 0, false)

	if err := c.add(signAt(t, w1, c.note, 0)); err != nil {
		t.Fatalf("add w1: %v", err)
	}
	want(false, 6, 1, false)
	want(true, 0, 0, false)

	if err := c.add(signAt(t, w2, c.note, 0)); err != nil {
		t.Fatalf("add w2: %v", err)
	}
	want(false, 6, 2, true)
	want(true, 6, 2, true)

	c.checkpointAt(t, 9)
	want(false, 9, 0, false)
	want(true, 6, 2, true)
	if h := c.readCosignedHead(t, true); h.Size != 9 {
		t.Fatalf("the tree size of a cosigned head = %d, want the current 9", h.Size)
	}
}

// TestReadCosignedHead_NoCosigners reads the head of a log that configures
// none: it has no report, and no checkpoint of it is cosigned.
func TestReadCosignedHead_NoCosigners(t *testing.T) {
	c := newCosignedLog(t, newCosignLog(t), 0)
	if h := c.readCosignedHead(t, false); h.Report != nil || !bytes.Equal(h.Checkpoint, c.note) {
		t.Fatalf("head = %+v, want the checkpoint and no report", h)
	}
	if h := c.readCosignedHead(t, true); h.Report != nil || h.Checkpoint != nil || h.CheckpointSize != 0 {
		t.Fatalf("cosigned head = %+v, want no checkpoint and no report", h)
	}
}

// TestReadCosignedHead_NoCheckpoint reads a head nobody has signed yet: the
// report names the threshold.
func TestReadCosignedHead_NoCheckpoint(t *testing.T) {
	l := newCosignLog(t)
	_, k := newTestCosigner(t, l, "w1.example.com")
	l.desc.Cosigners, l.desc.CosignThreshold = []CosignerKey{k}, 1
	c := &cosignedLog{cosignLog: l}
	l.chain, l.stg = NewChain(), memory.NewStorage()
	if err := l.chain.Create(l.stg, testLog, l.desc); err != nil {
		t.Fatalf("Create: %v", err)
	}
	for _, cosigned := range []bool{false, true} {
		if h := c.readCosignedHead(t, cosigned); h.Checkpoint != nil || h.Report == nil || h.Report.Threshold != 1 || h.Report.Cosigned {
			t.Fatalf("head, cosigned %v = %+v, want no checkpoint and a threshold of 1", cosigned, h)
		}
	}
}

// TestReadCosignedHead_StopsAtTheScanBound puts bare checkpoints after a
// cosigned one: it is found as the last one the read may look at, and no more
// once one further checkpoint is ahead of it.
func TestReadCosignedHead_StopsAtTheScanBound(t *testing.T) {
	l := newCosignLog(t)
	w, k := newTestCosigner(t, l, "w1.example.com")
	c := newCosignedLog(t, l, 1, k)
	if err := c.add(signAt(t, w, c.note, 0)); err != nil {
		t.Fatalf("add: %v", err)
	}
	const cosignedAt = 6
	for later := uint64(1); later <= MaxCosignedHeadScan; later++ {
		if later == MaxCosignedHeadScan {
			if h := c.readCosignedHead(t, true); h.CheckpointSize != cosignedAt || !h.Report.Cosigned {
				t.Fatalf("head with %d later checkpoints = %+v, want the cosigned one", later-1, h)
			}
		}
		if err := l.stg.Set(checkpointKey(testLog, cosignedAt+later), c.note); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if h := c.readCosignedHead(t, true); h.Checkpoint != nil || h.Report == nil || h.Report.Cosigned {
		t.Fatalf("head with %d later checkpoints = %+v, want none cosigned", MaxCosignedHeadScan, h)
	}
}

// TestReadCosignedHead_DamagedRecords checks that a stored checkpoint that no
// longer verifies, parses or is keyed as one fails the read.
func TestReadCosignedHead_DamagedRecords(t *testing.T) {
	l := newCosignLog(t)
	w, k := newTestCosigner(t, l, "w1.example.com")
	c := newCosignedLog(t, l, 1, k)
	signed := rewriteLastSignature(t, signAt(t, w, c.note, 0), func(sig []byte) []byte {
		sig[len(sig)-1] ^= 1
		return sig
	})
	for name, damage := range map[string]struct{ key, note []byte }{
		"bad line":  {checkpointKey(testLog, 6), signed},
		"no note":   {checkpointKey(testLog, 6), []byte("x")},
		"short key": {append(checkpointPrefix(testLog), 0xff), signed},
	} {
		if err := l.stg.Set(damage.key, damage.note); err != nil {
			t.Fatalf("%s: Set: %v", name, err)
		}
		for _, cosigned := range []bool{false, true} {
			var corrupt *CorruptTableError
			if _, err := ReadCosignedHead(l.stg, testLog, cosigned); !errors.As(err, &corrupt) {
				t.Errorf("%s, cosigned %v: %v, want *CorruptTableError", name, cosigned, err)
			}
		}
	}
}

func TestAddCosignatures_InvalidNoteRefused(t *testing.T) {
	base := newCosignLog(t)
	c, k := newTestCosigner(t, base, "w1.example.com")
	l := newCosignedLog(t, base, 1, k)
	forged := rewriteLastSignature(t, l.note, func(raw []byte) []byte { raw[len(raw)-1] ^= 1; return raw })
	line := strings.TrimPrefix(string(mustCosign(t, c, l.note, nil)), string(l.note))
	for name, note := range map[string][]byte{
		"not a note":          []byte("hello"),
		"no cosigner line":    l.note,
		"the log line forged": append(bytes.Clone(forged), line...),
	} {
		t.Run(name, func(t *testing.T) {
			assertRefused[*InvalidCosignedNoteError](t, l, note)
		})
	}
	short := rewriteLastSignature(t, mustCosign(t, c, l.note, nil), func(raw []byte) []byte { return raw[:len(raw)-1] })
	assertRefused[*CosignatureError](t, l, short)
}

// TestMergeCosignatures_VerifiesEachLine pins that the check before the
// propose refuses the whole note for one bad line.
func TestMergeCosignatures_VerifiesEachLine(t *testing.T) {
	base := newCosignLog(t)
	c1, k1 := newTestCosigner(t, base, "w1.example.com")
	c2, k2 := newMLDSACosigner(t, base, "w2.example.com")
	l := newCosignedLog(t, base, 1, k1, k2)
	good := mustCosign(t, c1, l.note, nil)
	if merged, err := l.desc.MergeCosignatures(l.note, good); err != nil || !bytes.Equal(merged, good) {
		t.Fatalf("MergeCosignatures = %q, %v; want the cosigned note", merged, err)
	}
	bad := rewriteLastSignature(t, mustCosign(t, c2, good, nil), func(raw []byte) []byte { raw[len(raw)-1] ^= 1; return raw })
	var ce *CosignatureError
	if _, err := l.desc.MergeCosignatures(l.note, bad); !errors.As(err, &ce) || ce.Cosigner != k2.Name {
		t.Fatalf("err = %v, want CosignatureError of %s", err, k2.Name)
	}
	if _, err := l.desc.MergeCosignatures([]byte("hello"), good); err == nil {
		t.Fatal("merged into a stored checkpoint that does not parse")
	}
}

func TestAddCosignatures_NeedsAStoredCheckpoint(t *testing.T) {
	base := newCosignLog(t)
	c, k := newTestCosigner(t, base, "w1.example.com")
	l := newCosignedLog(t, base, 1, k)
	cosigned := mustCosign(t, c, l.note, nil)

	unsigned, _ := l.grow(t, 8)
	later, err := c.Sign(unsigned, l.consistency(t, 6, 8), cosignTime)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	var missing *CheckpointNotFoundError
	if err := l.add(later); !errors.As(err, &missing) || missing.Size != 8 {
		t.Fatalf("err = %v, want CheckpointNotFoundError for 8", err)
	}
	if got := l.stored(t, 8); got != nil {
		t.Fatalf("a refused note stored a checkpoint %q", got)
	}

	absent := testLog
	absent.Log = "absent"
	if err := l.chain.AddCosignatures(l.stg, l.stg, absent, cosigned); !errors.As(err, new(*LogNotFoundError)) {
		t.Fatalf("absent log: err = %v, want LogNotFoundError", err)
	}
	if err := l.chain.AddCosignatures(l.stg, l.stg, LogID{}, cosigned); err == nil {
		t.Fatal("an empty log ID was accepted")
	}
}

// TestAddCosignatures_FullNote pins that a note never grows past the 16 lines
// a parser takes, and that a cosigner already on a full one can still renew
// its line.
func TestAddCosignatures_FullNote(t *testing.T) {
	base := newCosignLog(t)
	var signers []*Cosigner
	var keys []CosignerKey
	for i := range maxNoteSignatures {
		c, k := newTestCosigner(t, base, "w"+strconv.Itoa(i)+".example.com")
		signers, keys = append(signers, c), append(keys, k)
	}
	l := newCosignedLog(t, base, 1, keys...)
	last := len(signers) - 1
	for _, c := range signers[:last] {
		if err := l.add(mustCosign(t, c, l.note, nil)); err != nil {
			t.Fatalf("AddCosignatures of %s: %v", c.Name(), err)
		}
	}
	if got := assertRefused[*CosignatureError](t, l, mustCosign(t, signers[last], l.note, nil)); got.Cosigner != keys[last].Name {
		t.Fatalf("refused %s, want %s", got.Cosigner, keys[last].Name)
	}
	if err := l.add(signAt(t, signers[0], l.note, time.Hour)); err != nil {
		t.Fatalf("renewing a line of a full note: %v", err)
	}
	if report, err := l.desc.Cosigned(l.stored(t, 6)); err != nil || len(report.Cosignatures) != last {
		t.Fatalf("Cosigned = %+v, %v; want %d lines", report, err, last)
	}
}

func TestAddCosignatures_StorageFaults(t *testing.T) {
	base := newCosignLog(t)
	c, k := newTestCosigner(t, base, "w1.example.com")
	l := newCosignedLog(t, base, 1, k)
	cosigned := mustCosign(t, c, l.note, nil)
	ck := checkpointKey(testLog, 6)

	l.chain.BeginUpdate()
	if err := l.chain.AddCosignatures(getFailReader{Reader: l.stg, prefix: descriptorKey(testLog)}, l.stg, testLog, cosigned); !errors.Is(err, errStorageFault) {
		t.Errorf("descriptor read: err = %v, want the storage fault", err)
	}
	var re *TableReadError
	if err := l.chain.AddCosignatures(getFailReader{Reader: l.stg, prefix: ck}, l.stg, testLog, cosigned); !errors.As(err, &re) || !errors.Is(err, errStorageFault) {
		t.Errorf("checkpoint read: err = %v, want TableReadError", err)
	}
	var we *TableWriteError
	if err := l.chain.AddCosignatures(l.stg, failingWriter{Writer: l.stg, failSet: ck}, testLog, cosigned); !errors.As(err, &we) || !errors.Is(err, errStorageFault) {
		t.Errorf("write: err = %v, want TableWriteError", err)
	}
	if err := l.stg.Set(ck, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	var corrupt *CorruptTableError
	if err := l.add(cosigned); !errors.As(err, &corrupt) {
		t.Errorf("corrupt checkpoint: err = %v, want CorruptTableError", err)
	}
}
