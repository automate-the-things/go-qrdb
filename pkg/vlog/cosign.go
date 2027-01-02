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
	"crypto"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/transparency-dev/merkle/proof"
)

// A checkpoint cosignature is a C2SP checkpoint cosignature, at the revisions
// docs/reference/ pins (c2sp-tlog-cosignature.md and
// c2sp-tlog-checkpoint.md): a signature line of the checkpoint's note whose
// key name is the cosigner name, whose key ID is
//
//	SHA-256(<cosigner name> || "\n" || <signature type> || <public key>)[:4]
//
// and whose signature is the eight-byte big-endian POSIX timestamp followed
// by the algorithm's signature. An Ed25519 cosigner (signature type 0x04)
// signs
//
//	cosignature/v1
//	time <timestamp>
//	<the checkpoint's note text, extension lines included>
//
// and an ML-DSA-44 cosigner (signature type 0x06) signs, with an empty
// FIPS 204 context, the CosignedSubtree structure cosignedSubtree encodes.
// That structure holds no extension line, so an ML-DSA-44 cosignature says
// nothing about them.

// signatureMLDSA44 is the Type of an ML-DSA-44 cosigner key. Only a cosigner
// signs with it: SignatureType.Check refuses it for a log's head.
const signatureMLDSA44 SignatureType = "ml-dsa-44"

// cosignatureHeader is the first line of the message an Ed25519 cosignature
// signs.
const cosignatureHeader = "cosignature/v1\n"

// cosignedSubtreeLabel is the label a CosignedSubtree structure starts with.
const cosignedSubtreeLabel = "subtree/v1\n\x00"

// cosignatureTimestampSize is the size of the timestamp a cosignature line
// carries before its signature.
const cosignatureTimestampSize = 8

// cosignAlgorithm is how one type of cosigner key cosigns a checkpoint.
type cosignAlgorithm struct {
	// typeByte is the signature type byte of the key ID.
	typeByte byte

	// publicKeySize and signatureSize are the sizes, in bytes, of the
	// encoded public key and of the signature after the timestamp.
	publicKeySize int
	signatureSize int

	// message returns what the cosigner named name signs over c at
	// timestamp.
	message func(name string, timestamp uint64, c *Checkpoint) []byte

	// verify reports whether sig is a signature over msg by the encoded
	// public key pub, which is publicKeySize bytes.
	verify func(pub, msg, sig []byte) bool

	// zeroTimestamp is true when a checkpoint cosignature may carry the
	// timestamp 0. In a CosignedSubtree it marks a subtree cosignature,
	// which does not say that the tree is the latest one.
	zeroTimestamp bool
}

// cosignAlgorithms are the two cosignature algorithms tlog-cosignature
// defines, by the Type a cosigner key names.
var cosignAlgorithms = map[SignatureType]cosignAlgorithm{
	SignatureEd25519: {
		typeByte:      0x04,
		publicKeySize: ed25519.PublicKeySize,
		signatureSize: ed25519.SignatureSize,
		message: func(_ string, timestamp uint64, c *Checkpoint) []byte {
			return cosignedMessage(timestamp, c.Text)
		},
		verify: func(pub, msg, sig []byte) bool {
			return ed25519.Verify(pub, msg, sig)
		},
		zeroTimestamp: true,
	},
	signatureMLDSA44: {
		typeByte:      0x06,
		publicKeySize: mldsa.MLDSA44PublicKeySize,
		signatureSize: mldsa.MLDSA44SignatureSize,
		message: func(name string, timestamp uint64, c *Checkpoint) []byte {
			return cosignedSubtree(name, timestamp, c.Origin, c.Size, c.Root)
		},
		verify: func(pub, msg, sig []byte) bool {
			key, err := mldsa.NewPublicKey(mldsa.MLDSA44(), pub)
			return err == nil && mldsa.Verify(key, msg, sig, nil) == nil
		},
	},
}

// maxCosignerName is the longest cosigner name tlog-cosignature admits, in
// bytes.
const maxCosignerName = 255

// maxCosignatures is the most cosignatures a checkpoint can carry: a note
// holds at most maxNoteSignatures signature lines, and the log's own takes one
// of them. A log's CosignThreshold must be reachable within it.
const maxCosignatures = maxNoteSignatures - 1

// CosignerKey is one cosigner key a log's descriptor configures: its cosigner
// name, its type, its public key and the party that holds it. CosignThreshold
// counts parties, so a party that signs with a key of each type configures
// both, each under its own name, and counts once, when both have signed.
type CosignerKey struct {
	// Name is the cosigner name, the key name of its signature lines.
	Name string `json:"name"`

	// Type is the key's algorithm: "ed25519" or "ml-dsa-44". A key with no
	// type is refused.
	Type SignatureType `json:"type"`

	// Party names who holds the key, by the rules of a cosigner name. A key
	// with no party is refused.
	Party string `json:"party"`

	// PublicKey is the cosigner's public key: 32 bytes for Ed25519, the
	// 1312-byte FIPS 204 encoding for ML-DSA-44.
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

	// Cosignatures are the configured cosigner keys whose cosignature
	// verified, in the descriptor's order.
	Cosignatures []Cosignature

	// Threshold is the descriptor's CosignThreshold, a number of parties.
	Threshold int

	// Cosigned is true when the log has cosigners and at least Threshold
	// parties cosigned the checkpoint, each with every key it has.
	Cosigned bool
}

// CosignatureKeyHash returns the key ID of the checkpoint cosigner named name
// with public key pub, an ed25519.PublicKey or an ML-DSA-44
// *mldsa.PublicKey. Any other key is refused with an *InvalidCosignerError.
func CosignatureKeyHash(name string, pub crypto.PublicKey) (uint32, error) {
	t, raw, err := encodeCosignerKey(pub)
	if err != nil {
		return 0, err
	}
	return cosignatureKeyID(name, cosignAlgorithms[t].typeByte, raw), nil
}

// cosignatureKeyID returns the key ID of the cosigner named name with the
// encoded public key pub of the signature type typeByte.
func cosignatureKeyID(name string, typeByte byte, pub []byte) uint32 {
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{'\n', typeByte})
	h.Write(pub)
	return binary.BigEndian.Uint32(h.Sum(nil))
}

// encodeCosignerKey returns the type of pub and its encoding, as a
// CosignerKey records them.
func encodeCosignerKey(pub crypto.PublicKey) (SignatureType, []byte, error) {
	switch p := pub.(type) {
	case ed25519.PublicKey:
		if len(p) != ed25519.PublicKeySize {
			return "", nil, &InvalidCosignerError{Reason: "ed25519 public key of " + strconv.Itoa(len(p)) + " bytes"}
		}
		return SignatureEd25519, bytes.Clone(p), nil
	case *mldsa.PublicKey:
		if p == nil || p.Parameters() != mldsa.MLDSA44() {
			return "", nil, &InvalidCosignerError{Reason: "an ML-DSA cosigner key must be ML-DSA-44"}
		}
		return signatureMLDSA44, p.Bytes(), nil
	case nil:
		return "", nil, &InvalidCosignerError{Reason: "no public key"}
	default:
		return "", nil, &InvalidCosignerError{Reason: "key type " + reflect.TypeOf(pub).String() + " is neither Ed25519 nor ML-DSA-44"}
	}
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

// cosignedSubtree returns the CosignedSubtree structure of tlog-cosignature
// for the whole tree of size leaves with root, the message an ML-DSA-44
// checkpoint cosignature signs:
//
//	struct {
//	    uint8 label[12] = "subtree/v1\n\0";
//	    opaque cosigner_name<1..2^8-1>;
//	    uint64 timestamp;
//	    opaque log_origin<1..2^8-1>;
//	    uint64 start;
//	    uint64 end;
//	    uint8 hash[32];
//	} CosignedSubtree;
//
// name and origin are at most maxCosignerName bytes and root is 32: a
// descriptor, a Cosigner and Cosigned admit no other.
func cosignedSubtree(name string, timestamp uint64, origin string, size uint64, root []byte) []byte {
	msg := make([]byte, 0, len(cosignedSubtreeLabel)+1+len(name)+8+1+len(origin)+8+8+len(root))
	msg = append(msg, cosignedSubtreeLabel...)
	msg = append(msg, byte(len(name)))
	msg = append(msg, name...)
	msg = binary.BigEndian.AppendUint64(msg, timestamp)
	msg = append(msg, byte(len(origin)))
	msg = append(msg, origin...)
	msg = binary.BigEndian.AppendUint64(msg, 0)
	msg = binary.BigEndian.AppendUint64(msg, size)
	return append(msg, root...)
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
	if !validCosignerName(d.Origin) {
		return &InvalidDescriptorError{Reason: "a cosigned log's origin " + strconv.Quote(d.Origin) + " is not a C2SP name: non-empty UTF-8 of at most 255 bytes, without space, '+' or control character"}
	}
	names := make(map[string]bool, len(d.Cosigners))
	keys := make(map[string]bool, len(d.Cosigners))
	parties := make(map[string]int, len(d.Cosigners))
	for _, c := range d.Cosigners {
		if err := c.validate(); err != nil {
			return err
		}
		if names[c.Name] {
			return &InvalidDescriptorError{Reason: "cosigner " + c.Name + " configured twice"}
		}
		// tlog-cosignature: an operator's Ed25519 cosigners MUST use
		// distinct keys, since the Ed25519 message does not commit to the
		// name. A key of either type under two parties would count twice.
		if keys[string(c.PublicKey)] {
			return &InvalidDescriptorError{Reason: "cosigner " + c.Name + " shares its key with another cosigner"}
		}
		names[c.Name], keys[string(c.PublicKey)] = true, true
		parties[c.Party]++
	}
	if d.CosignThreshold < 1 || d.CosignThreshold > len(parties) {
		return &InvalidDescriptorError{Reason: "cosign threshold " + strconv.Itoa(d.CosignThreshold) + " outside 1.." + strconv.Itoa(len(parties)) + ", the number of parties"}
	}
	// The parties with the fewest keys meet the threshold with the fewest
	// signature lines.
	counts := make([]int, 0, len(parties))
	for _, n := range parties {
		counts = append(counts, n)
	}
	slices.Sort(counts)
	lines := 0
	for _, n := range counts[:d.CosignThreshold] {
		lines += n
	}
	if lines > maxCosignatures {
		return &InvalidDescriptorError{Reason: "cosign threshold " + strconv.Itoa(d.CosignThreshold) + " takes " + strconv.Itoa(lines) + " cosignatures, above " + strconv.Itoa(maxCosignatures) + ", the most a checkpoint holds beside the log's signature"}
	}
	return nil
}

// validate refuses a cosigner key a descriptor cannot carry.
func (k CosignerKey) validate() error {
	if !validCosignerName(k.Name) {
		return &InvalidDescriptorError{Reason: "invalid cosigner name " + strconv.Quote(k.Name)}
	}
	alg, ok := cosignAlgorithms[k.Type]
	if !ok {
		return &InvalidDescriptorError{Reason: "cosigner " + k.Name + " has key type " + strconv.Quote(string(k.Type)) + ", want " + string(SignatureEd25519) + " or " + string(signatureMLDSA44)}
	}
	if !validCosignerName(k.Party) {
		return &InvalidDescriptorError{Reason: "cosigner " + k.Name + " has invalid party " + strconv.Quote(k.Party)}
	}
	if len(k.PublicKey) != alg.publicKeySize {
		return &InvalidDescriptorError{Reason: "cosigner " + k.Name + " key is " + strconv.Itoa(len(k.PublicKey)) + " bytes, not a " + strconv.Itoa(alg.publicKeySize) + "-byte " + string(k.Type) + " key"}
	}
	return nil
}

// validCosignerName reports whether name is a C2SP cosigner name.
// tlog-cosignature builds a cosigned log's origin like one, and a party is
// named like one.
func validCosignerName(name string) bool {
	return ValidKeyName(name) && len(name) <= maxCosignerName
}

// verifyCosignature checks the signature line c carries from the cosigner key
// k. A line from that key that does not decode or verify fails the checkpoint;
// found is false when c carries no line from it.
func (c *Checkpoint) verifyCosignature(k CosignerKey) (timestamp uint64, found bool, err error) {
	alg := cosignAlgorithms[k.Type]
	want := cosignatureKeyID(k.Name, alg.typeByte, k.PublicKey)
	for _, s := range c.Signatures {
		if s.KeyName != k.Name || s.KeyHash != want {
			continue
		}
		if size := cosignatureTimestampSize + alg.signatureSize; len(s.Signature) != size {
			return 0, false, &CosignatureError{Cosigner: k.Name, Reason: "signature is " + strconv.Itoa(len(s.Signature)) + " bytes, want " + strconv.Itoa(size)}
		}
		timestamp = binary.BigEndian.Uint64(s.Signature)
		if timestamp == 0 && !alg.zeroTimestamp {
			return 0, false, &CosignatureError{Cosigner: k.Name, Reason: "timestamp 0 marks a subtree cosignature, not a checkpoint cosignature"}
		}
		if !alg.verify(k.PublicKey, alg.message(k.Name, timestamp, c), s.Signature[cosignatureTimestampSize:]) {
			return 0, false, &CosignatureError{Cosigner: k.Name, Reason: "does not verify"}
		}
		return timestamp, true, nil
	}
	return 0, false, nil
}

// Cosigned parses note, a checkpoint for the log, and reports which of the
// log's configured cosigner keys cosigned it, and whether the parties that
// hold them reach the log's CosignThreshold: a party counts once, and only when
// each of its keys cosigned. A line from a configured cosigner that does not
// verify fails the note; lines from keys outside the set, the log's own among
// them, are ignored. It does not verify the log's own signature: VerifyCheckpoint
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
	if len(c.Root) != sha256.Size {
		return CosignReport{}, malformedCheckpoint("root hash is " + strconv.Itoa(len(c.Root)) + " bytes, want " + strconv.Itoa(sha256.Size))
	}
	report := CosignReport{Size: c.Size, Root: bytes.Clone(c.Root), Threshold: d.CosignThreshold}
	parties := make(map[string]bool, len(d.Cosigners))
	short := make(map[string]bool, len(d.Cosigners))
	for _, k := range d.Cosigners {
		parties[k.Party] = true
		ts, found, err := c.verifyCosignature(k)
		if err != nil {
			return CosignReport{}, err
		}
		if !found {
			short[k.Party] = true
			continue
		}
		report.Cosignatures = append(report.Cosignatures, Cosignature{Cosigner: k.Name, Timestamp: ts})
	}
	report.Cosigned = len(d.Cosigners) > 0 && len(parties)-len(short) >= d.CosignThreshold
	return report, nil
}

// Cosigner is a C2SP checkpoint cosigner for one log: it cosigns a
// checkpoint the log signed only when the checkpoint is consistent with the
// last one it cosigned, so every checkpoint it cosigns for the log is
// consistent with every other (tlog-cosignature, "Cosigners"). It is safe
// for concurrent use; a caller that persists its state records Last after
// each Sign and starts the next Cosigner from it with Resume.
type Cosigner struct {
	name       string
	key        crypto.Signer
	alg        cosignAlgorithm
	publicKey  []byte
	keyHash    uint32
	log        Descriptor
	logKeyName string

	mu       sync.Mutex
	signed   bool
	lastSize uint64
	lastRoot []byte
}

// NewCosigner returns a cosigner named name, signing with key, for the log
// log whose checkpoints its key named logKeyName signs. The key is Ed25519 or
// ML-DSA-44, and signs the message it is given, unhashed. The cosigner has
// cosigned nothing yet: the first checkpoint it signs needs no consistency
// proof.
func NewCosigner(name string, key crypto.Signer, log Descriptor, logKeyName string) (*Cosigner, error) {
	c, err := newCosignerKey(name, key)
	if err != nil {
		return nil, err
	}
	if !ValidKeyName(logKeyName) {
		return nil, &InvalidCosignerError{Reason: "invalid log key name " + strconv.Quote(logKeyName)}
	}
	if log.Origin == "" || len(log.Keys) == 0 {
		return nil, &InvalidCosignerError{Reason: "the log has no origin or no key"}
	}
	if !validCosignerName(log.Origin) {
		return nil, &InvalidCosignerError{Reason: "log origin " + strconv.Quote(log.Origin) + " is not a C2SP name: non-empty UTF-8 of at most 255 bytes, without space, '+' or control character"}
	}
	c.log, c.logKeyName = log, logKeyName
	return c, nil
}

// newCosignerKey returns a cosigner with its name and key and no log.
func newCosignerKey(name string, key crypto.Signer) (*Cosigner, error) {
	if !validCosignerName(name) {
		return nil, &InvalidCosignerError{Reason: "invalid cosigner name " + strconv.Quote(name)}
	}
	switch k := key.(type) {
	case nil:
		return nil, &InvalidCosignerError{Reason: "no key"}
	case ed25519.PrivateKey:
		if len(k) != ed25519.PrivateKeySize {
			return nil, &InvalidCosignerError{Reason: "key is " + strconv.Itoa(len(k)) + " bytes, not an Ed25519 private key"}
		}
		key = ed25519.PrivateKey(bytes.Clone(k))
	case *mldsa.PrivateKey:
		if k == nil {
			return nil, &InvalidCosignerError{Reason: "no key"}
		}
	}
	t, pub, err := encodeCosignerKey(key.Public())
	if err != nil {
		return nil, err
	}
	alg := cosignAlgorithms[t]
	return &Cosigner{
		name:      name,
		key:       key,
		alg:       alg,
		publicKey: pub,
		keyHash:   cosignatureKeyID(name, alg.typeByte, pub),
	}, nil
}

// Name returns the cosigner name.
func (c *Cosigner) Name() string { return c.name }

// KeyHash returns the cosigner's key ID.
func (c *Cosigner) KeyHash() uint32 { return c.keyHash }

// PublicKey returns the cosigner's encoded public key, as a descriptor's
// CosignerKey records it.
func (c *Cosigner) PublicKey() []byte { return bytes.Clone(c.publicKey) }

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
	timestamp, err := c.timestamp(now)
	if err != nil {
		return nil, err
	}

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

	line, err := c.line(cp, timestamp)
	if err != nil {
		return nil, err
	}
	out := append(bytes.Clone(note), line...)
	if _, err := ParseCheckpoint(out); err != nil {
		// The note already carries the most signature lines a checkpoint
		// may.
		return nil, err
	}
	c.signed, c.lastSize, c.lastRoot = true, cp.Size, bytes.Clone(cp.Root)
	return out, nil
}

// timestamp returns now as a cosignature carries it.
func (c *Cosigner) timestamp(now time.Time) (uint64, error) {
	unix := now.Unix()
	if unix < 0 {
		return 0, &CosignatureError{Cosigner: c.name, Reason: "time " + now.UTC().Format(time.RFC3339) + " is before the Epoch"}
	}
	if unix == 0 && !c.alg.zeroTimestamp {
		return 0, &CosignatureError{Cosigner: c.name, Reason: "time is the Epoch, which marks a subtree cosignature"}
	}
	return uint64(unix), nil
}

// cosign returns c's signature line over cp at now. The caller has checked
// that cp extends the last checkpoint and has recorded it.
func (c *Cosigner) cosign(cp *Checkpoint, now time.Time) ([]byte, error) {
	timestamp, err := c.timestamp(now)
	if err != nil {
		return nil, err
	}
	return c.line(cp, timestamp)
}

// line signs cp at timestamp and returns the signature line.
func (c *Cosigner) line(cp *Checkpoint, timestamp uint64) ([]byte, error) {
	msg := c.alg.message(c.name, timestamp, cp)
	raw, err := c.key.Sign(rand.Reader, msg, crypto.Hash(0))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", &CosignatureError{Cosigner: c.name, Reason: "sign"}, err)
	}
	if !c.alg.verify(c.publicKey, msg, raw) {
		return nil, &CosignatureError{Cosigner: c.name, Reason: "the key's signature does not verify"}
	}
	sig := binary.BigEndian.AppendUint32(make([]byte, 0, 4+cosignatureTimestampSize+len(raw)), c.keyHash)
	sig = binary.BigEndian.AppendUint64(sig, timestamp)
	sig = append(sig, raw...)
	line := make([]byte, 0, len(noteSignaturePrefix)+len(c.name)+base64.StdEncoding.EncodedLen(len(sig))+2)
	line = append(line, noteSignaturePrefix...)
	line = append(line, c.name...)
	line = append(line, ' ')
	line = base64.StdEncoding.AppendEncode(line, sig)
	return append(line, '\n'), nil
}
