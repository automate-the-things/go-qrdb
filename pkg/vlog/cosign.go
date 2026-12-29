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
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"strconv"
	"sync"
	"time"

	"github.com/transparency-dev/merkle/proof"
)

// A checkpoint cosignature is a C2SP Ed25519 checkpoint cosignature, at the
// revisions docs/reference/ pins (c2sp-tlog-cosignature.md, "Ed25519", and
// c2sp-tlog-checkpoint.md, "Ed25519 Checkpoint Cosignatures"): a signature
// line of the checkpoint's note whose key name is the cosigner name, whose
// key ID is
//
//	SHA-256(<cosigner name> || "\n" || 0x04 || 32-byte public key)[:4]
//
// and whose signature is the eight-byte big-endian POSIX timestamp followed
// by the Ed25519 signature over
//
//	cosignature/v1
//	time <timestamp>
//	<the checkpoint's note text, extension lines included>

// cosignatureSignatureType is the signature type byte of an Ed25519
// checkpoint cosignature's key ID.
const cosignatureSignatureType = 0x04

// cosignatureHeader is the first line of the message a cosignature signs.
const cosignatureHeader = "cosignature/v1\n"

// cosignatureSize is the size of a cosignature line's signature after its
// key ID: the eight-byte timestamp and the Ed25519 signature.
const cosignatureSize = 8 + ed25519.SignatureSize

// maxCosignerName is the longest cosigner name tlog-cosignature admits, in
// bytes.
const maxCosignerName = 255

// maxCosignThreshold is the largest CosignThreshold a log may set: a
// checkpoint carries at most maxNoteSignatures signature lines, and the
// log's own signature line takes one of them, so no more cosignatures than
// this can ever sit on one note.
const maxCosignThreshold = maxNoteSignatures - 1

// CosignerKey is one cosigner a log's descriptor configures: its cosigner
// name and its Ed25519 public key.
type CosignerKey struct {
	// Name is the cosigner name, the key name of its signature lines.
	Name string `json:"name"`

	// PublicKey is the cosigner's 32-byte Ed25519 public key.
	PublicKey []byte `json:"public_key"`
}

// Cosignature is one cosignature Cosigned verified.
type Cosignature struct {
	// Cosigner is the cosigner name.
	Cosigner string

	// Timestamp is the POSIX time, in seconds, the cosigner signed at.
	Timestamp uint64
}

// CosignReport is what Cosigned finds on a checkpoint.
type CosignReport struct {
	// Size and Root are the checkpoint's tree size and root hash.
	Size uint64
	Root []byte

	// Cosignatures are the configured cosigners whose cosignature verified,
	// in the descriptor's order.
	Cosignatures []Cosignature

	// Threshold is the descriptor's CosignThreshold.
	Threshold int

	// Cosigned is true when the log has cosigners and at least Threshold
	// of them cosigned the checkpoint.
	Cosigned bool
}

// CosignatureKeyHash returns the key ID of the Ed25519 checkpoint cosigner
// named name with public key pub.
func CosignatureKeyHash(name string, pub ed25519.PublicKey) uint32 {
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{'\n', cosignatureSignatureType})
	h.Write(pub)
	return binary.BigEndian.Uint32(h.Sum(nil))
}

// cosignedMessage returns the message an Ed25519 checkpoint cosignature at
// timestamp signs over text, a checkpoint's note text.
func cosignedMessage(timestamp uint64, text []byte) []byte {
	msg := make([]byte, 0, len(cosignatureHeader)+len("time ")+20+1+len(text))
	msg = append(msg, cosignatureHeader...)
	msg = append(msg, "time "...)
	msg = strconv.AppendUint(msg, timestamp, 10)
	msg = append(msg, '\n')
	return append(msg, text...)
}

// validateCosigners refuses a cosigner set or threshold the descriptor
// cannot carry.
func (d Descriptor) validateCosigners() error {
	if len(d.Cosigners) == 0 {
		if d.CosignThreshold != 0 {
			return &InvalidDescriptorError{Reason: "cosign threshold " + strconv.Itoa(d.CosignThreshold) + " with no cosigners"}
		}
		return nil
	}
	if !validCosignOrigin(d.Origin) {
		return &InvalidDescriptorError{Reason: "a cosigned log's origin " + strconv.Quote(d.Origin) + " is not a C2SP name: non-empty UTF-8 of at most 255 bytes, without space, '+' or control character"}
	}
	names := make(map[string]bool, len(d.Cosigners))
	keys := make(map[string]bool, len(d.Cosigners))
	for _, c := range d.Cosigners {
		if !ValidKeyName(c.Name) || len(c.Name) > maxCosignerName {
			return &InvalidDescriptorError{Reason: "invalid cosigner name " + strconv.Quote(c.Name)}
		}
		if names[c.Name] {
			return &InvalidDescriptorError{Reason: "cosigner " + c.Name + " configured twice"}
		}
		if len(c.PublicKey) != ed25519.PublicKeySize {
			return &InvalidDescriptorError{Reason: "cosigner " + c.Name + " key is " + strconv.Itoa(len(c.PublicKey)) + " bytes, not a 32-byte Ed25519 key"}
		}
		// tlog-cosignature: an operator's cosigners MUST use distinct
		// keys, since the Ed25519 message does not commit to the name.
		if keys[string(c.PublicKey)] {
			return &InvalidDescriptorError{Reason: "cosigner " + c.Name + " shares its key with another cosigner"}
		}
		names[c.Name], keys[string(c.PublicKey)] = true, true
	}
	if d.CosignThreshold < 1 || d.CosignThreshold > len(d.Cosigners) {
		return &InvalidDescriptorError{Reason: "cosign threshold " + strconv.Itoa(d.CosignThreshold) + " outside 1.." + strconv.Itoa(len(d.Cosigners))}
	}
	if d.CosignThreshold > maxCosignThreshold {
		return &InvalidDescriptorError{Reason: "cosign threshold " + strconv.Itoa(d.CosignThreshold) + " above " + strconv.Itoa(maxCosignThreshold) + ", the most cosignatures a checkpoint holds beside the log's signature"}
	}
	return nil
}

// validCosignOrigin reports whether origin can be the log origin of a
// cosigned checkpoint: tlog-cosignature builds it like a cosigner name.
func validCosignOrigin(origin string) bool {
	return ValidKeyName(origin) && len(origin) <= maxCosignerName
}

// verifyCosignature checks the signature lines c carries from the cosigner
// named name with public key pub. A line from that cosigner that does not
// decode or verify fails the checkpoint; found is false when c carries no
// line from it.
func (c *Checkpoint) verifyCosignature(name string, pub ed25519.PublicKey) (timestamp uint64, found bool, err error) {
	want := CosignatureKeyHash(name, pub)
	for _, s := range c.Signatures {
		if s.KeyName != name || s.KeyHash != want {
			continue
		}
		if len(s.Signature) != cosignatureSize {
			return 0, false, &CosignatureError{Cosigner: name, Reason: "signature is " + strconv.Itoa(len(s.Signature)) + " bytes, want " + strconv.Itoa(cosignatureSize)}
		}
		timestamp = binary.BigEndian.Uint64(s.Signature)
		if !ed25519.Verify(pub, cosignedMessage(timestamp, c.Text), s.Signature[8:]) {
			return 0, false, &CosignatureError{Cosigner: name, Reason: "does not verify"}
		}
		return timestamp, true, nil
	}
	return 0, false, nil
}

// Cosigned parses note, a checkpoint for the log, and reports which of the
// log's configured cosigners cosigned it, and whether they reach the log's
// CosignThreshold. A line from a configured cosigner that does not verify
// fails the note; lines from keys outside the set, the log's own among them,
// are ignored. It does not verify the log's own signature: VerifyCheckpoint
// does. A log with no cosigners never reports a checkpoint co-signed.
func (d Descriptor) Cosigned(note []byte) (CosignReport, error) {
	if err := d.validateCosigners(); err != nil {
		return CosignReport{}, err
	}
	c, err := ParseCheckpoint(note)
	if err != nil {
		return CosignReport{}, err
	}
	if c.Origin != d.Origin {
		return CosignReport{}, &HeadSignatureError{Reason: "checkpoint origin " + strconv.Quote(c.Origin) + ", want " + strconv.Quote(d.Origin)}
	}
	report := CosignReport{Size: c.Size, Root: bytes.Clone(c.Root), Threshold: d.CosignThreshold}
	for _, k := range d.Cosigners {
		ts, found, err := c.verifyCosignature(k.Name, ed25519.PublicKey(k.PublicKey))
		if err != nil {
			return CosignReport{}, err
		}
		if found {
			report.Cosignatures = append(report.Cosignatures, Cosignature{Cosigner: k.Name, Timestamp: ts})
		}
	}
	report.Cosigned = len(d.Cosigners) > 0 && len(report.Cosignatures) >= d.CosignThreshold
	return report, nil
}

// Cosigner is a C2SP Ed25519 checkpoint cosigner for one log: it cosigns a
// checkpoint the log signed only when the checkpoint is consistent with the
// last one it cosigned, so every checkpoint it cosigns for the log is
// consistent with every other (tlog-cosignature, "Cosigners"). It is safe
// for concurrent use; a caller that persists its state records Last after
// each Sign and starts the next Cosigner from it with Resume.
type Cosigner struct {
	name       string
	key        ed25519.PrivateKey
	keyHash    uint32
	log        Descriptor
	logKeyName string

	mu       sync.Mutex
	signed   bool
	lastSize uint64
	lastRoot []byte
}

// NewCosigner returns a cosigner named name, signing with key, for the log
// log whose checkpoints its key named logKeyName signs. It has cosigned
// nothing yet: the first checkpoint it signs needs no consistency proof.
func NewCosigner(name string, key ed25519.PrivateKey, log Descriptor, logKeyName string) (*Cosigner, error) {
	if !ValidKeyName(name) || len(name) > maxCosignerName {
		return nil, &InvalidCosignerError{Reason: "invalid cosigner name " + strconv.Quote(name)}
	}
	if len(key) != ed25519.PrivateKeySize {
		return nil, &InvalidCosignerError{Reason: "key is " + strconv.Itoa(len(key)) + " bytes, not an Ed25519 private key"}
	}
	if !ValidKeyName(logKeyName) {
		return nil, &InvalidCosignerError{Reason: "invalid log key name " + strconv.Quote(logKeyName)}
	}
	if log.Origin == "" || len(log.Keys) == 0 {
		return nil, &InvalidCosignerError{Reason: "the log has no origin or no key"}
	}
	if !validCosignOrigin(log.Origin) {
		return nil, &InvalidCosignerError{Reason: "log origin " + strconv.Quote(log.Origin) + " is not a C2SP name: non-empty UTF-8 of at most 255 bytes, without space, '+' or control character"}
	}
	// An ed25519.PrivateKey of the right size always has a public half.
	pub, _ := key.Public().(ed25519.PublicKey)
	return &Cosigner{
		name:       name,
		key:        bytes.Clone(key),
		keyHash:    CosignatureKeyHash(name, pub),
		log:        log,
		logKeyName: logKeyName,
	}, nil
}

// Name returns the cosigner name.
func (c *Cosigner) Name() string { return c.name }

// KeyHash returns the cosigner's key ID.
func (c *Cosigner) KeyHash() uint32 { return c.keyHash }

// PublicKey returns the cosigner's public key, as a descriptor's
// CosignerKey records it.
func (c *Cosigner) PublicKey() ed25519.PublicKey {
	pub, _ := c.key.Public().(ed25519.PublicKey)
	return pub
}

// Resume starts c from a recorded last cosigned checkpoint of size and
// root, so the next checkpoint it signs must extend that one. It refuses a
// root that is not a SHA-256 tree hash, a size of 0 with a root other than
// the RFC 6962 empty-tree root, and a cosigner that has already signed: its
// own state is newer than any record. A refusal leaves c's state as it was.
func (c *Cosigner) Resume(size uint64, root []byte) error {
	if len(root) != sha256.Size {
		return &InvalidCosignerError{Reason: "recorded root is " + strconv.Itoa(len(root)) + " bytes, want " + strconv.Itoa(sha256.Size)}
	}
	if size == 0 && !bytes.Equal(root, hasher.EmptyRoot()) {
		return &InvalidCosignerError{Reason: "recorded size 0 with a root other than the empty-tree root"}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.signed {
		return &InvalidCosignerError{Reason: "resumed after signing"}
	}
	c.signed, c.lastSize, c.lastRoot = true, size, bytes.Clone(root)
	return nil
}

// Last returns the size and root of the last checkpoint c cosigned, or
// resumed from; ok is false when it has none.
func (c *Cosigner) Last() (size uint64, root []byte, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastSize, bytes.Clone(c.lastRoot), c.signed
}

// Sign returns note, a checkpoint the log signed, with c's cosignature at
// now added as its last signature line. It refuses a note the log's key
// named logKeyName did not sign or whose origin is not the log's, a
// checkpoint of size 0 whose root is not the RFC 6962 empty-tree root,
// and, with *CheckpointNotExtendingError, a checkpoint smaller than the
// last one c cosigned, of the same size with another root, or larger
// without a consistency proof from the last one that
// proof.VerifyConsistency accepts. The first checkpoint c signs needs no
// proof. A refusal leaves c's state as it was.
func (c *Cosigner) Sign(note []byte, consistency [][]byte, now time.Time) ([]byte, error) {
	if _, err := c.log.VerifyCheckpoint(c.logKeyName, note); err != nil {
		return nil, err
	}
	cp, err := ParseCheckpoint(note)
	if err != nil {
		return nil, err
	}
	if len(cp.Root) != sha256.Size {
		return nil, malformedCheckpoint("root hash is " + strconv.Itoa(len(cp.Root)) + " bytes, want " + strconv.Itoa(sha256.Size))
	}
	if cp.Size == 0 && !bytes.Equal(cp.Root, hasher.EmptyRoot()) {
		return nil, malformedCheckpoint("size 0 with a root other than the empty-tree root")
	}
	for _, s := range cp.Signatures {
		if s.KeyName == c.name && s.KeyHash == c.keyHash {
			return nil, &CosignatureError{Cosigner: c.name, Reason: "the note already carries its cosignature"}
		}
	}
	unix := now.Unix()
	if unix < 0 {
		return nil, &CosignatureError{Cosigner: c.name, Reason: "time " + now.UTC().Format(time.RFC3339) + " is before the Epoch"}
	}
	timestamp := uint64(unix)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.signed {
		if cp.Size < c.lastSize {
			return nil, &CheckpointNotExtendingError{LastSize: c.lastSize, Size: cp.Size, Reason: "smaller tree"}
		}
		if err := proof.VerifyConsistency(hasher, c.lastSize, cp.Size, consistency, c.lastRoot, cp.Root); err != nil {
			return nil, &CheckpointNotExtendingError{LastSize: c.lastSize, Size: cp.Size, Reason: err.Error()}
		}
	}

	sig := binary.BigEndian.AppendUint32(make([]byte, 0, 4+cosignatureSize), c.keyHash)
	sig = binary.BigEndian.AppendUint64(sig, timestamp)
	sig = append(sig, ed25519.Sign(c.key, cosignedMessage(timestamp, cp.Text))...)
	out := make([]byte, 0, len(note)+len(noteSignaturePrefix)+len(c.name)+base64.StdEncoding.EncodedLen(len(sig))+2)
	out = append(out, note...)
	out = append(out, noteSignaturePrefix...)
	out = append(out, c.name...)
	out = append(out, ' ')
	out = base64.StdEncoding.AppendEncode(out, sig)
	out = append(out, '\n')
	if _, err := ParseCheckpoint(out); err != nil {
		// The note already carries the most signature lines a checkpoint
		// may.
		return nil, err
	}
	c.signed, c.lastSize, c.lastRoot = true, cp.Size, bytes.Clone(cp.Root)
	return out, nil
}
