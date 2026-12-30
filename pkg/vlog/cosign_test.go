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
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/transparency-dev/merkle/proof"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// cosignTime is the time the tests cosign at.
var cosignTime = time.Unix(1765584000, 0)

// cosignLog is a log on a real tree, built with Chain, whose head-signing
// key the test holds.
type cosignLog struct {
	desc   Descriptor
	logKey ed25519.PrivateKey
	chain  *Chain
	stg    storage.Storage
	size   int
}

func newCosignLog(t *testing.T) *cosignLog {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	hk, err := NewHeadKey(FirstKeyVersion, KeyRef(FirstKeyVersion), pub)
	if err != nil {
		t.Fatalf("NewHeadKey: %v", err)
	}
	desc := testDescriptor(false)
	desc.Keys = []HeadKey{hk}
	c, stg := mustCreate(t, false)
	return &cosignLog{desc: desc, logKey: priv, chain: c, stg: stg}
}

// grow appends entries until the log holds n, and returns the checkpoint the
// log's key signs at n and the tree's root there.
func (l *cosignLog) grow(t *testing.T, n int) ([]byte, []byte) {
	t.Helper()
	mustAppend(t, l.chain, l.stg, l.size, n-l.size)
	l.size = n
	head, err := ReadHead(l.stg, testLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	if head.Size != uint64(n) || !bytes.Equal(head.Root, referenceTree(n).Hash()) {
		t.Fatalf("head = %d %x, want the reference tree's at %d", head.Size, head.Root, n)
	}
	return l.sign(t, head.Size, head.Root), head.Root
}

// sign returns the checkpoint for size and root that the log's key signs.
func (l *cosignLog) sign(t *testing.T, size uint64, root []byte) []byte {
	t.Helper()
	return signedCheckpoint(t, l.desc.Origin, l.logKey, size, root)
}

// consistency returns the log's consistency proof between size1 and size2.
func (l *cosignLog) consistency(t *testing.T, size1, size2 uint64) [][]byte {
	t.Helper()
	p, err := Consistency(l.stg, testLog, size1, size2)
	if err != nil {
		t.Fatalf("Consistency(%d, %d): %v", size1, size2, err)
	}
	return p
}

// signedCheckpoint renders the checkpoint for origin, size and root signed
// by key under the key name testLog.String().
func signedCheckpoint(t *testing.T, origin string, key ed25519.PrivateKey, size uint64, root []byte) []byte {
	t.Helper()
	pub, _ := key.Public().(ed25519.PublicKey)
	kh, err := KeyHash(testLog.String(), pub)
	if err != nil {
		t.Fatalf("KeyHash: %v", err)
	}
	h := SignedHead{Size: size, Root: root, SignatureType: SignatureEd25519, Signature: ed25519.Sign(key, CheckpointBody(origin, size, root))}
	note, err := RenderCheckpoint(origin, h, testLog.String(), kh)
	if err != nil {
		t.Fatalf("RenderCheckpoint: %v", err)
	}
	return note
}

// newTestCosigner returns an Ed25519 cosigner named name for l, and the
// descriptor's record of it, held by a party of the same name.
func newTestCosigner(t *testing.T, l *cosignLog, name string) (*Cosigner, CosignerKey) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return cosignerFor(t, l, name, priv), CosignerKey{Name: name, Type: SignatureEd25519, Party: name, PublicKey: priv[32:]}
}

// newMLDSACosigner is newTestCosigner with an ML-DSA-44 key.
func newMLDSACosigner(t *testing.T, l *cosignLog, name string) (*Cosigner, CosignerKey) {
	t.Helper()
	priv := mldsaKey(t, mldsa.MLDSA44())
	return cosignerFor(t, l, name, priv), CosignerKey{Name: name, Type: "ml-dsa-44", Party: name, PublicKey: priv.PublicKey().Bytes()}
}

// mldsaKey returns a new ML-DSA key of params.
func mldsaKey(t *testing.T, params mldsa.Parameters) *mldsa.PrivateKey {
	t.Helper()
	priv, err := mldsa.GenerateKey(params)
	if err != nil {
		t.Fatalf("mldsa.GenerateKey: %v", err)
	}
	return priv
}

// cosignerFor returns a cosigner named name for l that signs with key.
func cosignerFor(t *testing.T, l *cosignLog, name string, key crypto.Signer) *Cosigner {
	t.Helper()
	c, err := NewCosigner(name, key, l.desc, testLog.String())
	if err != nil {
		t.Fatalf("NewCosigner: %v", err)
	}
	return c
}

// mustCosign has c cosign note with proof.
func mustCosign(t *testing.T, c *Cosigner, note []byte, consistency [][]byte) []byte {
	t.Helper()
	out, err := c.Sign(note, consistency, cosignTime)
	if err != nil {
		t.Fatalf("Sign by %s: %v", c.Name(), err)
	}
	return out
}

// rewriteLastSignature returns note with its last signature line's decoded
// bytes (key ID and signature) passed through f.
func rewriteLastSignature(t *testing.T, note []byte, f func([]byte) []byte) []byte {
	t.Helper()
	body := strings.TrimSuffix(string(note), "\n")
	cut := strings.LastIndex(body, "\n")
	line := body[cut+1:]
	sp := strings.LastIndex(line, " ")
	raw, err := base64.StdEncoding.DecodeString(line[sp+1:])
	if err != nil {
		t.Fatalf("decode %q: %v", line, err)
	}
	return []byte(body[:cut+1] + line[:sp+1] + base64.StdEncoding.EncodeToString(f(raw)) + "\n")
}

// TestCosignedMessage_SpecExample checks the signed message against the
// signature input tlog-cosignature gives for its Ed25519 algorithm.
func TestCosignedMessage_SpecExample(t *testing.T) {
	root, err := base64.StdEncoding.DecodeString("CsUYapGGPo4dkMgIAUqom/Xajj7h2fB2MPA3j2jxq2I=")
	if err != nil {
		t.Fatal(err)
	}
	got := cosignedMessage(1679315147, CheckpointBody("example.com/behind-the-sofa", 20852163, root))
	want := "cosignature/v1\ntime 1679315147\nexample.com/behind-the-sofa\n20852163\nCsUYapGGPo4dkMgIAUqom/Xajj7h2fB2MPA3j2jxq2I=\n"
	if string(got) != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}

// TestCosignatureKeyHash_TypeByte checks the key ID is the SHA-256 of the
// name, a newline, 0x04 and the key, distinct from the same key's 0x01 log
// key ID.
func TestCosignatureKeyHash_TypeByte(t *testing.T) {
	pub := ed25519.PublicKey(bytes.Repeat([]byte{9}, ed25519.PublicKeySize))
	want := keyHashes[SignatureEd25519]("witness.example.com", pub)
	logID := binary.BigEndian.Uint32(want)
	got, err := CosignatureKeyHash("witness.example.com", pub)
	if err != nil {
		t.Fatalf("CosignatureKeyHash: %v", err)
	}
	if got == logID {
		t.Fatal("cosignature key ID equals the Ed25519 log key ID")
	}
	// The 0x01 hash with its type byte replaced is the cosignature ID.
	msg := append(append([]byte("witness.example.com"), '\n', 0x04), pub...)
	sum := sha256.Sum256(msg)
	if got != binary.BigEndian.Uint32(sum[:]) {
		t.Fatalf("key ID = %08x, want %08x", got, binary.BigEndian.Uint32(sum[:]))
	}
}

// TestCosignatureKeyHash_MLDSA44 checks an ML-DSA-44 cosigner's key ID is the
// SHA-256 of the name, a newline, 0x06 and the 1312-byte key, and that a key
// tlog-cosignature defines no cosignature for has none.
func TestCosignatureKeyHash_MLDSA44(t *testing.T) {
	pub := mldsaKey(t, mldsa.MLDSA44()).PublicKey()
	msg := append([]byte("witness.example.com\n\x06"), pub.Bytes()...)
	if len(msg) != len("witness.example.com")+2+1312 {
		t.Fatalf("hashed message is %d bytes", len(msg))
	}
	sum := sha256.Sum256(msg)
	got, err := CosignatureKeyHash("witness.example.com", pub)
	if err != nil {
		t.Fatalf("CosignatureKeyHash: %v", err)
	}
	if want := binary.BigEndian.Uint32(sum[:]); got != want {
		t.Fatalf("key ID = %08x, want %08x", got, want)
	}

	for name, bad := range map[string]crypto.PublicKey{
		"no key":          nil,
		"nil ML-DSA key":  (*mldsa.PublicKey)(nil),
		"ML-DSA-65":       mldsaKey(t, mldsa.MLDSA65()).PublicKey(),
		"short Ed25519":   ed25519.PublicKey(make([]byte, 31)),
		"unsupported key": &ecdsa.PublicKey{},
	} {
		var ice *InvalidCosignerError
		if _, err := CosignatureKeyHash("w", bad); !errors.As(err, &ice) {
			t.Fatalf("%s: CosignatureKeyHash = %v, want *InvalidCosignerError", name, err)
		}
	}
}

// TestCosigner_MLDSA44SignsCosignedSubtree checks an ML-DSA-44 cosignature is
// the timestamp and a FIPS 204 signature, with an empty context, over the
// CosignedSubtree structure of tlog-cosignature, spelled out here byte by
// byte.
func TestCosigner_MLDSA44SignsCosignedSubtree(t *testing.T) {
	l := newCosignLog(t)
	key := mldsaKey(t, mldsa.MLDSA44())
	const name = "witness.example.com"
	w := cosignerFor(t, l, name, key)
	if !bytes.Equal(w.PublicKey(), key.PublicKey().Bytes()) {
		t.Fatal("PublicKey is not the FIPS 204 encoding")
	}
	note, root := l.grow(t, 5)
	signed := mustCosign(t, w, note, nil)

	cp, err := ParseCheckpoint(signed)
	if err != nil {
		t.Fatalf("ParseCheckpoint: %v", err)
	}
	line := cp.Signatures[len(cp.Signatures)-1]
	if line.KeyName != name || line.KeyHash != w.KeyHash() || len(line.Signature) != 8+2420 {
		t.Fatalf("line = %s %08x, %d bytes", line.KeyName, line.KeyHash, len(line.Signature))
	}
	ts := []byte{0, 0, 0, 0, 0x69, 0x3c, 0xac, 0x80} // cosignTime
	if !bytes.Equal(line.Signature[:8], ts) {
		t.Fatalf("timestamp = %x, want %x", line.Signature[:8], ts)
	}
	want := bytes.Join([][]byte{
		[]byte("subtree/v1\n\x00"),
		{byte(len(name))}, []byte(name),
		ts,
		{byte(len(l.desc.Origin))}, []byte(l.desc.Origin),
		{0, 0, 0, 0, 0, 0, 0, 0},
		{0, 0, 0, 0, 0, 0, 0, 5},
		root,
	}, nil)
	if err := mldsa.Verify(key.PublicKey(), want, line.Signature[8:], nil); err != nil {
		t.Fatalf("signature over the CosignedSubtree structure: %v", err)
	}

	desc := l.desc
	desc.Cosigners = []CosignerKey{{Name: name, Type: "ml-dsa-44", Party: name, PublicKey: w.PublicKey()}}
	desc.CosignThreshold = 1
	report, err := desc.Cosigned(signed)
	if err != nil || !report.Cosigned || len(report.Cosignatures) != 1 || report.Cosignatures[0].Timestamp != uint64(cosignTime.Unix()) {
		t.Fatalf("Cosigned = %+v, %v", report, err)
	}

	for name, f := range map[string]func([]byte) []byte{
		"signature":      func(raw []byte) []byte { raw[len(raw)-1] ^= 1; return raw },
		"timestamp":      func(raw []byte) []byte { raw[4+7] ^= 1; return raw },
		"short":          func(raw []byte) []byte { return raw[:4+8+64] },
		"zero timestamp": func(raw []byte) []byte { return zeroTimestamp(t, key, w, cp, raw) },
	} {
		var ce *CosignatureError
		if _, err := desc.Cosigned(rewriteLastSignature(t, signed, f)); !errors.As(err, &ce) {
			t.Fatalf("%s: Cosigned = %v, want *CosignatureError", name, err)
		}
	}

	// The Epoch marks a subtree cosignature, so no checkpoint is cosigned at it.
	fresh := cosignerFor(t, l, name, key)
	var ce *CosignatureError
	if _, err := fresh.Sign(note, nil, time.Unix(0, 0)); !errors.As(err, &ce) {
		t.Fatalf("Sign at the Epoch = %v, want *CosignatureError", err)
	}
	if _, _, ok := fresh.Last(); ok {
		t.Fatal("a refused Sign moved the cosigner's state")
	}
}

// zeroTimestamp returns raw, a line's key ID and cosignature of cp by w,
// replaced by a valid signature at timestamp 0: a subtree cosignature.
func zeroTimestamp(t *testing.T, key *mldsa.PrivateKey, w *Cosigner, cp *Checkpoint, raw []byte) []byte {
	t.Helper()
	sig, err := key.Sign(nil, cosignedSubtree(w.Name(), 0, cp.Origin, cp.Size, cp.Root), crypto.Hash(0))
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return append(append(raw[:4:4], make([]byte, 8)...), sig...)
}

// fixedSigner is a crypto.Signer that returns sig and err for any message.
type fixedSigner struct {
	pub crypto.PublicKey
	sig []byte
	err error
}

func (f fixedSigner) Public() crypto.PublicKey { return f.pub }

func (f fixedSigner) Sign(io.Reader, []byte, crypto.SignerOpts) ([]byte, error) {
	return f.sig, f.err
}

// TestCosigner_FailingSigner checks that a key that does not sign, or whose
// signature does not verify, leaves the cosigner as it was.
func TestCosigner_FailingSigner(t *testing.T) {
	l := newCosignLog(t)
	note, _ := l.grow(t, 3)
	pub := mldsaKey(t, mldsa.MLDSA44()).PublicKey()
	for name, key := range map[string]fixedSigner{
		"error":         {pub: pub, err: errors.New("token removed")},
		"bad signature": {pub: pub, sig: make([]byte, 2420)},
	} {
		w := cosignerFor(t, l, "witness.example.com", key)
		var ce *CosignatureError
		_, err := w.Sign(note, nil, cosignTime)
		if !errors.As(err, &ce) {
			t.Fatalf("%s: Sign = %v, want *CosignatureError", name, err)
		}
		if key.err != nil && !errors.Is(err, key.err) {
			t.Fatalf("%s: Sign = %v, does not wrap the signer's error", name, err)
		}
		if _, _, ok := w.Last(); ok {
			t.Fatalf("%s: the cosigner's state moved", name)
		}
	}
}

// TestDescriptor_Cosigned_CountsAPartyOnce checks that a party that cosigned
// with two keys counts once towards the threshold.
func TestDescriptor_Cosigned_CountsAPartyOnce(t *testing.T) {
	l := newCosignLog(t)
	e1, ke1 := newTestCosigner(t, l, "ed.witness1.example.com")
	m1, km1 := newMLDSACosigner(t, l, "pq.witness1.example.com")
	w2, k2 := newTestCosigner(t, l, "witness2.example.com")
	ke1.Party, km1.Party = "witness1.example.com", "witness1.example.com"
	desc := l.desc
	desc.Cosigners = []CosignerKey{ke1, km1, k2}
	desc.CosignThreshold = 2

	note, _ := l.grow(t, 5)
	both := mustCosign(t, m1, mustCosign(t, e1, note, nil), nil)
	report, err := desc.Cosigned(both)
	if err != nil {
		t.Fatalf("Cosigned: %v", err)
	}
	if report.Cosigned || len(report.Cosignatures) != 2 {
		t.Fatalf("two cosignatures of one party met a threshold of two: %+v", report)
	}
	report, err = desc.Cosigned(mustCosign(t, w2, both, nil))
	if err != nil || !report.Cosigned || len(report.Cosignatures) != 3 {
		t.Fatalf("two parties cosigned: %+v, %v", report, err)
	}

	// Three keys are two parties, so a threshold of three is out of reach.
	desc.CosignThreshold = 3
	var ide *InvalidDescriptorError
	if _, err := desc.Cosigned(both); !errors.As(err, &ide) {
		t.Fatalf("threshold above the parties: %v, want *InvalidDescriptorError", err)
	}
}

// TestDescriptor_Cosigned_PartyWithTwoKeysNeedsBoth checks that a party with
// an Ed25519 and an ML-DSA-44 key counts only when both cosigned.
func TestDescriptor_Cosigned_PartyWithTwoKeysNeedsBoth(t *testing.T) {
	l := newCosignLog(t)
	e, ke := newTestCosigner(t, l, "ed.witness.example.com")
	m, km := newMLDSACosigner(t, l, "pq.witness.example.com")
	ke.Party, km.Party = "witness.example.com", "witness.example.com"
	desc := l.desc
	desc.Cosigners = []CosignerKey{ke, km}
	desc.CosignThreshold = 1

	note, _ := l.grow(t, 5)
	edOnly := mustCosign(t, e, note, nil)
	pqOnly := mustCosign(t, m, note, nil)
	for name, tc := range map[string]struct {
		note  []byte
		lines int
		want  bool
	}{
		"neither":      {note, 0, false},
		"Ed25519 only": {edOnly, 1, false},
		"ML-DSA only":  {pqOnly, 1, false},
		"both":         {mustCosign(t, m, edOnly, nil), 2, true},
	} {
		report, err := desc.Cosigned(tc.note)
		if err != nil || report.Cosigned != tc.want || len(report.Cosignatures) != tc.lines {
			t.Fatalf("%s: Cosigned = %+v, %v, want %v with %d cosignatures", name, report, err, tc.want, tc.lines)
		}
	}
	// A second key that does not verify fails the note.
	bad := rewriteLastSignature(t, mustCosign(t, m, edOnly, nil), func(raw []byte) []byte { raw[len(raw)-1] ^= 1; return raw })
	var ce *CosignatureError
	if _, err := desc.Cosigned(bad); !errors.As(err, &ce) || ce.Cosigner != km.Name {
		t.Fatalf("Cosigned = %v, want *CosignatureError by %s", err, km.Name)
	}
}

// TestDescriptor_Cosigned_ShortRoot checks that a checkpoint whose root is no
// SHA-256 tree hash is refused.
func TestDescriptor_Cosigned_ShortRoot(t *testing.T) {
	l := newCosignLog(t)
	_, root := l.grow(t, 4)
	var hse *HeadSignatureError
	if _, err := l.desc.Cosigned(l.sign(t, 4, root[:16])); !errors.As(err, &hse) {
		t.Fatalf("Cosigned = %v, want *HeadSignatureError", err)
	}
}

// TestDescriptor_Cosigned_Threshold checks that a checkpoint is co-signed
// exactly when the threshold of configured cosigners cosigned it, and that
// lines from keys outside the set do not count.
func TestDescriptor_Cosigned_Threshold(t *testing.T) {
	l := newCosignLog(t)
	w1, k1 := newTestCosigner(t, l, "witness1.example.com")
	w2, k2 := newTestCosigner(t, l, "witness2.example.com")
	_, k3 := newTestCosigner(t, l, "witness3.example.com")
	outsider, _ := newTestCosigner(t, l, "outsider.example.com")
	desc := l.desc
	desc.Cosigners = []CosignerKey{k1, k2, k3}
	desc.CosignThreshold = 2

	note, root := l.grow(t, 5)
	one := mustCosign(t, w1, note, nil)
	report, err := desc.Cosigned(one)
	if err != nil {
		t.Fatalf("Cosigned(one): %v", err)
	}
	if report.Cosigned || len(report.Cosignatures) != 1 || report.Threshold != 2 || report.Size != 5 || !bytes.Equal(report.Root, root) {
		t.Fatalf("one short of the threshold: %+v", report)
	}

	withOutsider := mustCosign(t, outsider, one, nil)
	if report, err := desc.Cosigned(withOutsider); err != nil || report.Cosigned || len(report.Cosignatures) != 1 {
		t.Fatalf("a cosignature outside the set counted: %+v, %v", report, err)
	}

	two := mustCosign(t, w2, withOutsider, nil)
	report, err = desc.Cosigned(two)
	if err != nil {
		t.Fatalf("Cosigned(two): %v", err)
	}
	if !report.Cosigned || len(report.Cosignatures) != 2 {
		t.Fatalf("threshold reached but not co-signed: %+v", report)
	}
	for i, want := range []string{k1.Name, k2.Name} {
		if c := report.Cosignatures[i]; c.Cosigner != want || c.Timestamp != uint64(cosignTime.Unix()) {
			t.Fatalf("cosignature %d = %+v, want %s at %d", i, c, want, cosignTime.Unix())
		}
	}
	// The log's own line still verifies beside the cosignatures.
	if _, err := desc.VerifyCheckpoint(testLog.String(), two); err != nil {
		t.Fatalf("VerifyCheckpoint of the cosigned note: %v", err)
	}

	if report, err := l.desc.Cosigned(two); err != nil || report.Cosigned || len(report.Cosignatures) != 0 {
		t.Fatalf("a log with no cosigners: %+v, %v", report, err)
	}

	moved := desc
	moved.Origin = "db.example.com/other"
	var hse *HeadSignatureError
	if _, err := moved.Cosigned(two); !errors.As(err, &hse) {
		t.Fatalf("other origin: %v, want *HeadSignatureError", err)
	}
	if _, err := desc.Cosigned([]byte("x")); !errors.As(err, &hse) {
		t.Fatalf("malformed: %v, want *HeadSignatureError", err)
	}
	broken := desc
	broken.CosignThreshold = 4
	var ide *InvalidDescriptorError
	if _, err := broken.Cosigned(two); !errors.As(err, &ide) {
		t.Fatalf("invalid cosigner set: %v, want *InvalidDescriptorError", err)
	}
}

// TestDescriptor_Cosigned_ThresholdAtNoteCapacity: a log with 15 cosigners
// and threshold 15 is co-signed once each has signed, filling the note's 16
// signature lines with the log's own; a 16th cosigner is refused on that
// note and its state does not move.
func TestDescriptor_Cosigned_ThresholdAtNoteCapacity(t *testing.T) {
	l := newCosignLog(t)
	desc := l.desc
	signers := make([]*Cosigner, 15)
	for i := range signers {
		var k CosignerKey
		signers[i], k = newTestCosigner(t, l, "witness"+strconv.Itoa(i+1)+".example.com")
		desc.Cosigners = append(desc.Cosigners, k)
	}
	desc.CosignThreshold = 15
	if err := desc.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}

	note, root := l.grow(t, 4)
	bare := note
	for _, w := range signers {
		note = mustCosign(t, w, note, nil)
	}
	report, err := desc.Cosigned(note)
	if err != nil {
		t.Fatalf("Cosigned: %v", err)
	}
	if !report.Cosigned || len(report.Cosignatures) != 15 || report.Threshold != 15 || !bytes.Equal(report.Root, root) {
		t.Fatalf("15 of 15 cosigned: %+v", report)
	}

	extra, _ := newTestCosigner(t, l, "witness16.example.com")
	mustCosign(t, extra, bare, nil)
	if out, err := extra.Sign(note, nil, cosignTime); err == nil {
		t.Fatalf("a 17th signature line was accepted:\n%s", out)
	}
	if size, last, ok := extra.Last(); !ok || size != 4 || !bytes.Equal(last, root) {
		t.Fatalf("refused Sign moved the cosigner's state: %d %x %v", size, last, ok)
	}
}

// TestDescriptor_Cosigned_BadLineFailsNote checks that a line from a
// configured cosigner that does not verify fails the note.
func TestDescriptor_Cosigned_BadLineFailsNote(t *testing.T) {
	l := newCosignLog(t)
	w1, k1 := newTestCosigner(t, l, "witness1.example.com")
	desc := l.desc
	desc.Cosigners = []CosignerKey{k1}
	desc.CosignThreshold = 1
	note, _ := l.grow(t, 3)
	signed := mustCosign(t, w1, note, nil)
	if report, err := desc.Cosigned(signed); err != nil || !report.Cosigned {
		t.Fatalf("Cosigned: %+v, %v", report, err)
	}
	for name, f := range map[string]func([]byte) []byte{
		"signature": func(raw []byte) []byte { raw[len(raw)-1] ^= 1; return raw },
		"timestamp": func(raw []byte) []byte { raw[4+7] ^= 1; return raw },
		"short":     func(raw []byte) []byte { return raw[:4+8+10] },
	} {
		t.Run(name, func(t *testing.T) {
			bad := rewriteLastSignature(t, signed, f)
			var ce *CosignatureError
			if _, err := desc.Cosigned(bad); !errors.As(err, &ce) || ce.Cosigner != k1.Name {
				t.Fatalf("Cosigned = %v, want *CosignatureError by %s", err, k1.Name)
			}
		})
	}
	text := bytes.Replace(signed, []byte("\n3\n"), []byte("\n2\n"), 1)
	if _, err := desc.Cosigned(text); err == nil {
		t.Fatal("a cosignature over another tree size verified")
	}
}

// TestCosigner_RefusesNonExtending checks the cosigner signs a real
// extension of the last checkpoint it signed and refuses every checkpoint
// inconsistent with it, without moving its state.
func TestCosigner_RefusesNonExtending(t *testing.T) {
	l := newCosignLog(t)
	w, _ := newTestCosigner(t, l, "witness.example.com")
	note3, root3 := l.grow(t, 3)
	note5, root5 := l.grow(t, 5)
	note8, root8 := l.grow(t, 8)

	if _, _, ok := w.Last(); ok {
		t.Fatal("a new cosigner has a last checkpoint")
	}
	mustCosign(t, w, note5, nil)

	refused := map[string]struct {
		note  []byte
		proof [][]byte
	}{
		"smaller size":          {note3, nil},
		"smaller size w/ proof": {note3, l.consistency(t, 3, 5)},
		"same size other root":  {l.sign(t, 5, bytes.Repeat([]byte{1}, 32)), nil},
		"missing proof":         {note8, nil},
		"proof from other size": {note8, l.consistency(t, 3, 8)},
		"tampered proof": {note8, func() [][]byte {
			p := l.consistency(t, 5, 8)
			p[0] = bytes.Clone(p[0])
			p[0][0] ^= 1
			return p
		}()},
	}
	for name, tc := range refused {
		t.Run(name, func(t *testing.T) {
			var cne *CheckpointNotExtendingError
			if _, err := w.Sign(tc.note, tc.proof, cosignTime); !errors.As(err, &cne) || cne.LastSize != 5 {
				t.Fatalf("Sign = %v, want *CheckpointNotExtendingError from size 5", err)
			}
			if size, root, ok := w.Last(); !ok || size != 5 || !bytes.Equal(root, root5) {
				t.Fatalf("state moved on a refusal: %d %x", size, root)
			}
		})
	}

	// The same checkpoint again, and a real extension, are signed.
	mustCosign(t, w, note5, nil)
	cosigned8 := mustCosign(t, w, note8, l.consistency(t, 5, 8))
	if size, root, ok := w.Last(); !ok || size != 8 || !bytes.Equal(root, root8) {
		t.Fatalf("Last after extending = %d %x", size, root)
	}
	if err := proof.VerifyConsistency(hasher, 3, 8, l.consistency(t, 3, 8), root3, root8); err != nil {
		t.Fatalf("the log's own proof: %v", err)
	}

	var ce *CosignatureError
	if _, err := w.Sign(cosigned8, nil, cosignTime); !errors.As(err, &ce) {
		t.Fatalf("note already cosigned: %v, want *CosignatureError", err)
	}
	if _, err := w.Sign(note8, nil, time.Unix(-1, 0)); !errors.As(err, &ce) {
		t.Fatalf("time before the Epoch: %v, want *CosignatureError", err)
	}
}

// TestCosigner_SignsOnlyTheLogsCheckpoints checks the cosigner refuses a
// note the log's key did not sign, or for another origin.
func TestCosigner_SignsOnlyTheLogsCheckpoints(t *testing.T) {
	l := newCosignLog(t)
	w, _ := newTestCosigner(t, l, "witness.example.com")
	_, root := l.grow(t, 4)
	_, other, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var hse *HeadSignatureError
	for name, note := range map[string][]byte{
		"other key":    signedCheckpoint(t, l.desc.Origin, other, 4, root),
		"other origin": signedCheckpoint(t, "db.example.com/other", l.logKey, 4, root),
		"malformed":    []byte("x"),
		"short root":   l.sign(t, 4, root[:16]),
	} {
		if _, err := w.Sign(note, nil, cosignTime); !errors.As(err, &hse) {
			t.Fatalf("%s: Sign = %v, want *HeadSignatureError", name, err)
		}
	}
	if _, _, ok := w.Last(); ok {
		t.Fatal("a refused note moved the cosigner's state")
	}
}

// TestCosigner_Resume checks a cosigner started from a recorded last
// checkpoint holds to it.
func TestCosigner_Resume(t *testing.T) {
	l := newCosignLog(t)
	note3, _ := l.grow(t, 3)
	_, root5 := l.grow(t, 5)
	note8, _ := l.grow(t, 8)
	w, _ := newTestCosigner(t, l, "witness.example.com")
	var ice *InvalidCosignerError
	if err := w.Resume(5, root5[:31]); !errors.As(err, &ice) {
		t.Fatalf("short root: %v, want *InvalidCosignerError", err)
	}
	if err := w.Resume(5, root5); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	var cne *CheckpointNotExtendingError
	if _, err := w.Sign(note3, nil, cosignTime); !errors.As(err, &cne) || cne.LastSize != 5 || cne.Size != 3 {
		t.Fatalf("Sign below the recorded size = %v", err)
	}
	if _, err := w.Sign(note8, nil, cosignTime); !errors.As(err, &cne) {
		t.Fatalf("Sign without a proof from the recorded checkpoint = %v", err)
	}
	mustCosign(t, w, note8, l.consistency(t, 5, 8))
	if err := w.Resume(5, root5); !errors.As(err, &ice) {
		t.Fatalf("Resume after signing: %v, want *InvalidCosignerError", err)
	}
}

// TestCosigner_EmptyTreeRoot checks that a size-0 checkpoint is cosigned,
// or resumed from, only with the RFC 6962 empty-tree root.
func TestCosigner_EmptyTreeRoot(t *testing.T) {
	l := newCosignLog(t)
	zeros := make([]byte, 32)
	w, _ := newTestCosigner(t, l, "witness.example.com")
	var hse *HeadSignatureError
	if _, err := w.Sign(signedCheckpoint(t, l.desc.Origin, l.logKey, 0, zeros), nil, cosignTime); !errors.As(err, &hse) {
		t.Fatalf("Sign of an empty checkpoint with a zero root = %v, want *HeadSignatureError", err)
	}
	if _, _, ok := w.Last(); ok {
		t.Fatal("Last after a refused empty checkpoint reports a cosigned checkpoint")
	}
	mustCosign(t, w, signedCheckpoint(t, l.desc.Origin, l.logKey, 0, hasher.EmptyRoot()), nil)
	if size, root, ok := w.Last(); !ok || size != 0 || !bytes.Equal(root, hasher.EmptyRoot()) {
		t.Fatalf("Last = %d, %x, %v, want the empty tree", size, root, ok)
	}

	r, _ := newTestCosigner(t, l, "resumed.example.com")
	var ice *InvalidCosignerError
	if err := r.Resume(0, zeros); !errors.As(err, &ice) {
		t.Fatalf("Resume(0, zeros) = %v, want *InvalidCosignerError", err)
	}
	if _, _, ok := r.Last(); ok {
		t.Fatal("Last after a refused Resume reports a recorded checkpoint")
	}
	if err := r.Resume(0, hasher.EmptyRoot()); err != nil {
		t.Fatalf("Resume(0, empty root): %v", err)
	}
}

// TestNewCosigner_Refusals checks NewCosigner refuses a cosigner it cannot
// run.
func TestNewCosigner_Refusals(t *testing.T) {
	l := newCosignLog(t)
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		name    string
		key     crypto.Signer
		log     Descriptor
		keyName string
	}{
		"empty name":          {"", key, l.desc, testLog.String()},
		"name with space":     {"a b", key, l.desc, testLog.String()},
		"name with plus":      {"a+b", key, l.desc, testLog.String()},
		"name too long":       {strings.Repeat("a", 256), key, l.desc, testLog.String()},
		"short key":           {"w", key[:32], l.desc, testLog.String()},
		"no key":              {"w", nil, l.desc, testLog.String()},
		"nil ML-DSA key":      {"w", (*mldsa.PrivateKey)(nil), l.desc, testLog.String()},
		"ML-DSA-65 key":       {"w", mldsaKey(t, mldsa.MLDSA65()), l.desc, testLog.String()},
		"ECDSA key":           {"w", ecKey, l.desc, testLog.String()},
		"no public key":       {"w", fixedSigner{}, l.desc, testLog.String()},
		"bad log key name":    {"w", key, l.desc, ""},
		"log without keys":    {"w", key, testDescriptor(false), testLog.String()},
		"origin with space":   {"w", key, withOrigin(l.desc, "a b"), testLog.String()},
		"origin with plus":    {"w", key, withOrigin(l.desc, "a+b"), testLog.String()},
		"origin too long":     {"w", key, withOrigin(l.desc, strings.Repeat("a", 256)), testLog.String()},
		"origin with control": {"w", key, withOrigin(l.desc, "a\x01b"), testLog.String()},
	} {
		var ice *InvalidCosignerError
		if _, err := NewCosigner(tc.name, tc.key, tc.log, tc.keyName); !errors.As(err, &ice) {
			t.Fatalf("%s: NewCosigner = %v, want *InvalidCosignerError", name, err)
		}
	}
	if _, err := NewCosigner("w", key, withOrigin(l.desc, strings.Repeat("a", 255)), testLog.String()); err != nil {
		t.Fatalf("NewCosigner with a 255-byte origin: %v", err)
	}
}

// withOrigin returns d with its origin replaced.
func withOrigin(d Descriptor, origin string) Descriptor {
	d.Origin = origin
	return d
}

func TestDescriptor_CosignedOriginRefusals(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, origin := range map[string]string{
		"space":   "a b",
		"plus":    "a+b",
		"256":     strings.Repeat("a", 256),
		"control": "a\x01b",
	} {
		plain := withOrigin(testDescriptor(false), origin)
		if name != "control" {
			if err := plain.Validate(); err != nil {
				t.Fatalf("%s: descriptor without cosigners: %v", name, err)
			}
		}
		cosigned := plain
		cosigned.Cosigners = []CosignerKey{{Name: "w", Type: SignatureEd25519, Party: "w", PublicKey: pub}}
		cosigned.CosignThreshold = 1
		var ide *InvalidDescriptorError
		if err := cosigned.Validate(); !errors.As(err, &ide) {
			t.Fatalf("%s: descriptor with cosigners = %v, want *InvalidDescriptorError", name, err)
		}
	}
	ok := withOrigin(testDescriptor(false), strings.Repeat("a", 255))
	ok.Cosigners = []CosignerKey{{Name: "w", Type: SignatureEd25519, Party: "w", PublicKey: pub}}
	ok.CosignThreshold = 1
	if err := ok.Validate(); err != nil {
		t.Fatalf("255-byte origin with cosigners: %v", err)
	}
}
