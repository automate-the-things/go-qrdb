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

package encfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// algorithmsFor returns the stored algorithm header of alg.
func algorithmsFor(t *testing.T, alg algparams.Header) algorithmHeader {
	t.Helper()
	h, err := newAlgorithmHeader(alg)
	if err != nil {
		t.Fatalf("newAlgorithmHeader(%+v): %v", alg, err)
	}
	return h
}

// defaultAlgorithms is the algorithm header a new file carries by default.
func defaultAlgorithms(t *testing.T) algorithmHeader {
	t.Helper()
	return algorithmsFor(t, algparams.Header{AEAD: algparams.AES256GCM})
}

// withReserved returns a copy of a stored header or object whose reserved
// bytes are reserved followed by zeros.
func withReserved(raw, reserved []byte) []byte {
	out := bytes.Clone(raw)
	field := out[offReserved : offReserved+lenReserved]
	clear(field)
	copy(field, reserved)
	return out
}

// openers is every way to read a stored header, each as a function of the
// file's or object's bytes. The files are append logs and data files, opened
// read-only and read-write.
func openers(t *testing.T, b barrierKEK) map[string]func(raw []byte) error {
	t.Helper()
	fs := New(filesys.Default, b)
	file := func(name string, open func(string) (filesys.File, error)) func([]byte) error {
		return func(raw []byte) error {
			dir := t.TempDir()
			writeInRoot(t, dir, name, raw)
			f, err := open(filepath.Join(dir, name))
			if err == nil {
				_ = f.Close()
			}
			return err
		}
	}
	return map[string]func([]byte) error{
		"readHeader": func(raw []byte) error {
			_, err := readHeader(bytes.NewReader(raw), b)
			return err
		},
		"Open data file":          file("000001.sst", fs.Open),
		"Open append log":         file("000002.log", fs.Open),
		"OpenReadWrite data file": file("000001.sst", fs.OpenReadWrite),
		"OpenReadWrite log":       file("000002.log", fs.OpenReadWrite),
		"OpenObject": func(raw []byte) error {
			_, err := OpenObject(b, testObjName, raw)
			return err
		},
		"ObjectLogicalSize": func(raw []byte) error {
			_, err := ObjectLogicalSize(raw[:fixedHeaderSize], int64(len(raw)))
			return err
		},
	}
}

// TestHeader_Version1Refused: a file or object written before the algorithm
// header names no algorithm. Every open refuses it, also when its version byte
// is changed to the current one: no algorithm is assumed.
func TestHeader_Version1Refused(t *testing.T) {
	b := newFakeBarrier(t)
	sealed, err := SealObject(b, testObjName, []byte("payload"))
	if err != nil {
		t.Fatalf("SealObject: %v", err)
	}
	version1 := withReserved(sealed, nil)
	version1[offVersion] = 1
	old := map[string][]byte{"version 1 object": version1}
	for _, f := range formatgolden.Fixtures(t, encfsHeaderFormat) {
		if f.Version == 1 {
			old["version 1 fixture"] = f.Data
		}
	}
	if len(old) != 2 {
		t.Fatal("the version 1 fixture is gone")
	}
	for source, raw := range old {
		relabelled := bytes.Clone(raw)
		relabelled[offVersion] = headerVersion
		for name, open := range openers(t, b) {
			if err := open(raw); !errors.Is(err, ErrUnsupportedVersion) {
				t.Errorf("%s, %s: %v, want ErrUnsupportedVersion", source, name, err)
			}
			var missing *algparams.MissingHeaderError
			if err := open(relabelled); !errors.As(err, &missing) || !errors.Is(err, ErrInvalidHeader) {
				t.Errorf("%s relabelled, %s: %v, want *algparams.MissingHeaderError", source, name, err)
			}
		}
	}
}

// TestHeader_AlgorithmMismatchWithSealedCopyRefused replaces the algorithm
// header stored in the clear with another valid one that names the same AEAD.
// It parses, and the DEK unwraps, but it is not the header sealed with the
// DEK.
func TestHeader_AlgorithmMismatchWithSealedCopyRefused(t *testing.T) {
	b := newFakeBarrier(t)
	sealed, err := SealObject(b, testObjName, []byte("payload"))
	if err != nil {
		t.Fatalf("SealObject: %v", err)
	}
	other := algorithmsFor(t, algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256})
	changed := withReserved(sealed, other.stored)
	for name, open := range openers(t, b) {
		if name == "ObjectLogicalSize" {
			continue // it has no barrier to open the sealed copy with
		}
		var malformed *algparams.MalformedHeaderError
		if err := open(changed); !errors.As(err, &malformed) || !errors.Is(err, ErrInvalidHeader) {
			t.Errorf("%s: %v, want *algparams.MalformedHeaderError and ErrInvalidHeader", name, err)
		}
	}
	if _, err := OpenObject(b, testObjName, sealed); err != nil {
		t.Errorf("the unchanged object: %v", err)
	}
}

// TestHeader_SealedCopyIncomplete covers a wrapped DEK that opens but carries
// no algorithm header: the DEK cut short, the DEK alone, and the DEK with only
// its flags.
func TestHeader_SealedCopyIncomplete(t *testing.T) {
	b := newFakeBarrier(t)
	h, err := newHeader(b)
	if err != nil {
		t.Fatalf("newHeader: %v", err)
	}
	complete := wrappedDEKPlaintext(h.DEK[:], h.Flags, h.Algorithms.stored)
	for _, n := range []int{0, dekSize - 1, dekSize, dekSize + 1} {
		if h.WrappedDEK, err = b.Encrypt(complete[:n]); err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		if _, err := readHeader(bytes.NewReader(h.marshal()), b); !errors.Is(err, ErrCorruptDEK) {
			t.Errorf("%d bytes sealed: %v, want ErrCorruptDEK", n, err)
		}
	}
}

// TestObject_HeaderSelectsAEAD reads an object with nothing but the AEAD its
// own header names, and shows that the header's bytes are authenticated with
// every block and that no algorithm stands in for one the header does not give.
func TestObject_HeaderSelectsAEAD(t *testing.T) {
	b := newFakeBarrier(t)
	plain := objectPlaintext(t, BlockSize+7)
	sealed, err := SealObject(b, testObjName, plain)
	if err != nil {
		t.Fatalf("SealObject: %v", err)
	}
	reserved := sealed[offReserved : offReserved+lenReserved]
	alg, rest, err := algparams.Parse(reserved)
	if err != nil {
		t.Fatalf("the object names no algorithm: %v", err)
	}
	if want := (algparams.Header{AEAD: algparams.AES256GCM}); alg != want {
		t.Errorf("header = %+v, want %+v", alg, want)
	}
	stored := reserved[:len(reserved)-len(rest)]
	h, err := readHeader(bytes.NewReader(sealed), b)
	if err != nil {
		t.Fatalf("readHeader: %v", err)
	}
	aead, err := alg.NewAEAD(h.DEK[:])
	if err != nil {
		t.Fatalf("NewAEAD: %v", err)
	}
	if aead.Overhead() != BlockOverhead {
		t.Errorf("the AEAD adds %d bytes to a block, the layout has %d", aead.Overhead(), BlockOverhead)
	}

	payload := sealed[objectHeaderSize(sealed):]
	var got []byte
	for i, block := range [][]byte{payload[:CiphertextBlockSize], payload[CiphertextBlockSize:]} {
		bound := objectAAD(testObjName, uint64(i), i == 1)
		pt, err := aead.Open(nil, nil, block, append(bytes.Clone(stored), bound...))
		if err != nil {
			t.Fatalf("block %d under the AEAD the header names: %v", i, err)
		}
		got = append(got, pt...)
		if _, err := aead.Open(nil, nil, block, bound); err == nil {
			t.Errorf("block %d does not bind the algorithm header", i)
		}
	}
	if !bytes.Equal(got, plain) {
		t.Error("the blocks do not give the plaintext back")
	}

	// A name of the same length the build does not have.
	unknown := bytes.Replace(stored, []byte(algparams.AES256GCM), []byte("AES-512-GCM"), 1)
	for name, open := range openers(t, b) {
		var unsupported *algparams.UnsupportedAlgorithmError
		if err := open(withReserved(sealed, unknown)); !errors.As(err, &unsupported) || unsupported.Name != "AES-512-GCM" {
			t.Errorf("%s, unknown AEAD: %v, want *algparams.UnsupportedAlgorithmError", name, err)
		}
	}

	// A header that is authentic and names no AEAD.
	h.Algorithms = algorithmsFor(t, algparams.Header{MAC: algparams.HMACSHA256})
	if h.WrappedDEK, err = b.Encrypt(wrappedDEKPlaintext(h.DEK[:], h.Flags, h.Algorithms.stored)); err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	var none *algparams.UnsupportedAlgorithmError
	if _, err := OpenObject(b, testObjName, append(h.marshal(), payload...)); !errors.As(err, &none) || none.Name != "" {
		t.Errorf("no AEAD named: %v, want *algparams.UnsupportedAlgorithmError with no name", err)
	}
}

// TestFile_BindsAlgorithmHeader opens each kind of sealed unit of a file, a
// fixed-size block, a frame and a commit slot, under the same DEK and AEAD
// with another algorithm header.
func TestFile_BindsAlgorithmHeader(t *testing.T) {
	dek := bytes.Repeat([]byte{7}, dekSize)
	crypto := func(alg algparams.Header) *blockCrypto {
		c, err := newBlockCrypto(algorithmsFor(t, alg), dek)
		if err != nil {
			t.Fatalf("newBlockCrypto: %v", err)
		}
		return c
	}
	writer := crypto(algparams.Header{AEAD: algparams.AES256GCM})
	block, err := writer.encrypt([]byte("abc"))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	frame, err := writer.sealFrame([]byte("abc"), 0)
	if err != nil {
		t.Fatalf("sealFrame: %v", err)
	}
	commit := writer.sealCommit(commitRecord{}, 0)

	for name, tc := range map[string]struct {
		alg   algparams.Header
		opens bool
	}{
		"same header":    {algparams.Header{AEAD: algparams.AES256GCM}, true},
		"another header": {algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256}, false},
	} {
		c := crypto(tc.alg)
		if _, err := c.decrypt(block); (err == nil) != tc.opens {
			t.Errorf("%s, block: %v", name, err)
		}
		if _, err := c.openFrame(frame[frameLenSize:], 0, 3); (err == nil) != tc.opens {
			t.Errorf("%s, frame: %v", name, err)
		}
		if _, ok := c.openCommit(commit, 0); ok != tc.opens {
			t.Errorf("%s, commit slot: opened = %v", name, ok)
		}
	}
}

// TestAlgorithmHeader_FitsReservedBytes: identifiers are names, so the size of
// the header varies. One that does not fit is refused, never cut, on writing
// and on reading; bytes after it are zero or refused.
func TestAlgorithmHeader_FitsReservedBytes(t *testing.T) {
	malformed := func(name string, err error) {
		t.Helper()
		var want *algparams.MalformedHeaderError
		if !errors.As(err, &want) || !errors.Is(err, ErrInvalidHeader) {
			t.Errorf("%s: %v, want *algparams.MalformedHeaderError and ErrInvalidHeader", name, err)
		}
	}

	// The longest header of today's registry, stored and read back.
	longest := algorithmsFor(t, algparams.Header{
		AEAD: algparams.AES256GCM, KDF: algparams.HKDFSHA256, MAC: algparams.HMACSHA256, KDFOutputLength: 32,
	})
	field := make([]byte, lenReserved)
	copy(field, longest.stored)
	got, err := readAlgorithmHeader(field)
	if err != nil || got.Header != longest.Header || !bytes.Equal(got.stored, longest.stored) {
		t.Errorf("read back %+v, %v; want %+v", got, err, longest)
	}

	field[len(field)-1] = 1
	_, err = readAlgorithmHeader(field)
	malformed("a byte after the header", err)

	if err := checkAlgorithmHeaderSize(lenReserved); err != nil {
		t.Errorf("a header that fills the reserved bytes: %v", err)
	}
	malformed("one byte too long to write", checkAlgorithmHeaderSize(lenReserved+1))

	// A header whose names run past the reserved bytes.
	long := bytes.Repeat([]byte{'A'}, lenReserved)
	long[0], long[1] = 1, lenReserved
	_, err = readAlgorithmHeader(long)
	malformed("too long to read", err)

	if _, err := newAlgorithmHeader(algparams.Header{}); err == nil {
		t.Error("a header that names no algorithm was accepted for writing")
	}
}

// TestHeader_SizeCoversSealedCopy: the size fields of the file header count
// the algorithm header sealed with the DEK.
func TestHeader_SizeCoversSealedCopy(t *testing.T) {
	h, err := newHeader(identityKEK{})
	if err != nil {
		t.Fatalf("newHeader: %v", err)
	}
	raw := h.marshal()
	wrapped := dekSize + 1 + len(defaultAlgorithms(t).stored)
	if got := int(binary.LittleEndian.Uint32(raw[offWrappedDEKLen:])); got != wrapped {
		t.Errorf("wrapped DEK size = %d, want %d", got, wrapped)
	}
	if got := objectHeaderSize(raw); got != fixedHeaderSize+wrapped || got != len(raw) {
		t.Errorf("header size = %d of %d bytes, want %d", got, len(raw), fixedHeaderSize+wrapped)
	}
}
