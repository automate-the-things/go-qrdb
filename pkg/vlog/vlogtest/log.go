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

// Package vlogtest holds a verifiable log in memory for tests of a cosigner:
// one that can sign any history of itself, a forked one too.
package vlogtest

import (
	"context"
	"crypto/x509"
	"testing"

	"github.com/transparency-dev/merkle/rfc6962"
	"github.com/transparency-dev/merkle/testonly"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// LogKeyName is the key name of a Log's own signature line.
const LogKeyName = "log.example.com/key"

// Log is a log of its own, with the key that signs its checkpoints.
type Log struct {
	Origin string

	signer vlog.HeadSigner
	key    []byte
	tree   *testonly.Tree
}

// NewLog returns a log of origin with a fresh Ed25519 key and entries.
func NewLog(t testing.TB, origin string, entries ...string) *Log {
	t.Helper()
	key, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, vlog.FirstKeyVersion)
	if err != nil {
		t.Fatalf("vlogtest: GenerateSigningKey: %v", err)
	}
	signer, err := vlog.NewSoftwareHeadSigner(LogKeyName, key)
	if err != nil {
		t.Fatalf("vlogtest: NewSoftwareHeadSigner: %v", err)
	}
	der, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil {
		t.Fatalf("vlogtest: MarshalPKIXPublicKey: %v", err)
	}
	l := &Log{Origin: origin, signer: signer, key: der, tree: testonly.New(rfc6962.DefaultHasher)}
	l.Append(entries...)
	return l
}

// WithEntries returns another history under l's origin and key.
func (l *Log) WithEntries(entries ...string) *Log {
	other := &Log{Origin: l.Origin, signer: l.signer, key: l.key, tree: testonly.New(rfc6962.DefaultHasher)}
	other.Append(entries...)
	return other
}

// Append adds entries.
func (l *Log) Append(entries ...string) {
	for _, e := range entries {
		l.tree.AppendData([]byte(e))
	}
}

// Size is the number of entries.
func (l *Log) Size() uint64 { return l.tree.Size() }

// PublicKey is the key the checkpoints verify with, PKIX DER.
func (l *Log) PublicKey() []byte { return l.key }

// Watch returns the watch of l with cosigners.
func (l *Log) Watch(cosigners ...vlog.WatchCosigner) vlog.Watch {
	return vlog.Watch{Origin: l.Origin, LogKeyName: LogKeyName, LogKeys: [][]byte{l.key}, Cosigners: cosigners}
}

// Checkpoint returns the signed checkpoint of the first size entries.
func (l *Log) Checkpoint(t testing.TB, size uint64) []byte {
	t.Helper()
	return l.CheckpointOf(t, size, l.tree.HashAt(size))
}

// CheckpointOf returns a signed checkpoint of any size and root.
func (l *Log) CheckpointOf(t testing.TB, size uint64, root []byte) []byte {
	t.Helper()
	head, err := vlog.SignHead(context.Background(), l.signer, l.Origin, size, root)
	if err != nil {
		t.Fatalf("vlogtest: SignHead: %v", err)
	}
	note, err := vlog.RenderCheckpoint(l.Origin, head, LogKeyName, l.signer.KeyHash())
	if err != nil {
		t.Fatalf("vlogtest: RenderCheckpoint: %v", err)
	}
	return note
}

// Consistency returns the proof from the tree of size1 entries to size2's.
func (l *Log) Consistency(t testing.TB, size1, size2 uint64) [][]byte {
	t.Helper()
	hashes, err := l.tree.ConsistencyProof(size1, size2)
	if err != nil {
		t.Fatalf("vlogtest: ConsistencyProof(%d, %d): %v", size1, size2, err)
	}
	return hashes
}

// VerifyCosigned fails unless each of w's cosigners has signed checkpoint in
// lines, and lines hold nothing else.
func VerifyCosigned(t testing.TB, w vlog.Watch, checkpoint, lines []byte) {
	t.Helper()
	d := vlog.Descriptor{Origin: w.Origin, CosignThreshold: len(w.Cosigners)}
	d.Keys = []vlog.HeadKey{{Version: vlog.FirstKeyVersion, PublicKey: w.LogKeys[0]}}
	for _, c := range w.Cosigners {
		d.Cosigners = append(d.Cosigners, vlog.CosignerKey{Name: c.Name, Type: c.Type, Party: c.Name, PublicKey: c.PublicKey})
	}
	report, err := d.Cosigned(append(append([]byte(nil), checkpoint...), lines...))
	if err != nil {
		t.Fatalf("vlogtest: Cosigned: %v", err)
	}
	if !report.Cosigned || len(report.Cosignatures) != len(w.Cosigners) {
		t.Fatalf("vlogtest: report = %+v, want %d cosigners", report, len(w.Cosigners))
	}
}
