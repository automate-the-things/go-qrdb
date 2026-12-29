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
	"encoding/base64"
	"encoding/binary"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// AddCosignatures stages the cosignature lines of note into id's stored
// checkpoint for the size note names, so the lines travel with the checkpoint
// wherever it is read. note must carry the text of the stored checkpoint, and
// every line of it must come from a configured cosigner of the log or be one
// of the log's own lines as stored. A line replaces the one the same cosigner
// key already has there unless its timestamp is older, so adding the same
// notes in any order stores the same newest lines.
//
// The signatures are not verified here, as Checkpoint does not verify the
// log's: the proposing service verifies them (Descriptor.MergeCosignatures)
// and so does every client, and apply stays independent of a verifier's
// version.
func (c *Chain) AddCosignatures(r storage.Reader, w Writer, id LogID, note []byte) error {
	if err := id.Validate(); err != nil {
		return err
	}
	added, err := parseCosignedNote(note)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	w = c.staging(w)

	if _, ok := c.logs[id]; !ok {
		return &LogNotFoundError{ID: id}
	}
	get := c.stagedGet(r)
	desc, err := readDescriptor(get, id)
	if err != nil {
		return err
	}
	ck := checkpointKey(id, added.Size)
	raw, err := get(ck)
	if err != nil {
		return &TableReadError{Err: err}
	}
	if raw == nil {
		return &CheckpointNotFoundError{Size: added.Size}
	}
	stored, err := ParseCheckpoint(raw)
	if err != nil {
		return &CorruptTableError{Key: string(ck), Reason: err.Error()}
	}
	merged, err := desc.mergeCosignatures(stored, added)
	if err != nil {
		return err
	}
	if bytes.Equal(merged, raw) {
		return nil
	}
	if err := w.Set(ck, merged); err != nil {
		return &TableWriteError{Err: err}
	}
	c.staged[string(ck)] = merged
	return nil
}

// MergeCosignatures returns stored, the log's checkpoint, with the
// cosignature lines of note added, as Chain.AddCosignatures stores it, after
// verifying each of those lines. It refuses the whole note for one line that
// does not verify, for a line of a cosigner the log does not configure, and
// for another text than the stored checkpoint's.
func (d Descriptor) MergeCosignatures(stored, note []byte) ([]byte, error) {
	added, err := parseCosignedNote(note)
	if err != nil {
		return nil, err
	}
	prior, err := ParseCheckpoint(stored)
	if err != nil {
		return nil, err
	}
	merged, err := d.mergeCosignatures(prior, added)
	if err != nil {
		return nil, err
	}
	for _, k := range d.Cosigners {
		if _, _, err := added.verifyCosignature(k); err != nil {
			return nil, err
		}
	}
	return merged, nil
}

// parseCosignedNote parses note, a checkpoint note a caller handed in with
// cosignature lines.
func parseCosignedNote(note []byte) (*Checkpoint, error) {
	c, err := ParseCheckpoint(note)
	if err != nil {
		return nil, &InvalidCosignedNoteError{Reason: err.Error()}
	}
	return c, nil
}

// mergeCosignatures returns the note of stored with the cosignature lines of
// added. It checks everything about them but the signatures themselves.
func (d Descriptor) mergeCosignatures(stored, added *Checkpoint) ([]byte, error) {
	if !bytes.Equal(stored.Text, added.Text) {
		return nil, &CheckpointTextMismatchError{Size: added.Size}
	}
	lines := stored.Signatures
	cosigned := false
	for _, s := range added.Signatures {
		at := -1
		for i, p := range lines {
			if p.KeyName == s.KeyName && p.KeyHash == s.KeyHash {
				at = i
				break
			}
		}
		alg, ok := d.cosignerOf(s)
		if !ok {
			// The log's own line comes back with the checkpoint the
			// cosigner was given; it adds nothing and may not change.
			if at < 0 {
				return nil, &UnknownCosignerError{Cosigner: s.KeyName}
			}
			if !bytes.Equal(lines[at].Signature, s.Signature) {
				return nil, &InvalidCosignedNoteError{Reason: "the signature by key " + s.KeyName + " is not the stored one"}
			}
			continue
		}
		cosigned = true
		if size := cosignatureTimestampSize + alg.signatureSize; len(s.Signature) != size {
			return nil, &CosignatureError{Cosigner: s.KeyName, Reason: "signature is " + strconv.Itoa(len(s.Signature)) + " bytes, want " + strconv.Itoa(size)}
		}
		switch {
		case at < 0 && len(lines) >= maxNoteSignatures:
			return nil, &CosignatureError{Cosigner: s.KeyName, Reason: "the checkpoint already holds " + strconv.Itoa(maxNoteSignatures) + " signatures, the most a note carries"}
		case at < 0:
			lines = append(lines, s)
		case binary.BigEndian.Uint64(s.Signature) >= binary.BigEndian.Uint64(lines[at].Signature):
			lines[at] = s
		}
	}
	if !cosigned {
		return nil, &InvalidCosignedNoteError{Reason: "no line of a cosigner"}
	}
	return renderNote(stored.Text, lines), nil
}

// cosignerOf returns the algorithm of the configured cosigner key s names,
// false when the log configures no such key.
func (d Descriptor) cosignerOf(s NoteSignature) (cosignAlgorithm, bool) {
	for _, k := range d.Cosigners {
		alg, ok := cosignAlgorithms[k.Type]
		if ok && k.Name == s.KeyName && cosignatureKeyID(k.Name, alg.typeByte, k.PublicKey) == s.KeyHash {
			return alg, true
		}
	}
	return cosignAlgorithm{}, false
}

// renderNote returns the signed note of text, final newline included, with
// the signature lines sigs.
func renderNote(text []byte, sigs []NoteSignature) []byte {
	note := append(bytes.Clone(text), '\n')
	for _, s := range sigs {
		note = append(note, noteSignaturePrefix...)
		note = append(note, s.KeyName...)
		note = append(note, ' ')
		note = base64.StdEncoding.AppendEncode(note, append(binary.BigEndian.AppendUint32(nil, s.KeyHash), s.Signature...))
		note = append(note, '\n')
	}
	return note
}
