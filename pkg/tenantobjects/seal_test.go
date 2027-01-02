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

package tenantobjects

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

var updateGolden = flag.Bool("update", false, "write a golden file that does not exist yet")

// sealTestStores gives every tenant a store of its own.
type sealTestStores struct {
	mu     sync.Mutex
	stores map[string]kvstore.KVStore
}

func (r *sealTestStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stores[tenantID] == nil {
		r.stores[tenantID] = kvstore.NewMemoryKVStore()
	}
	return r.stores[tenantID], nil
}

// keyringSealer seals content keys with a real tenant keyring.
type keyringSealer struct{ keyring *dek.Keyring }

func (k keyringSealer) sealContentKey(ctx context.Context, tenantID, _ string, contentKey, aad []byte) (string, []byte, error) {
	sealed, err := k.keyring.Encrypt(ctx, tenantID, contentKey, aad)
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf("#%d", sealed.Version), sealed.Ciphertext, nil
}

func (k keyringSealer) openContentKey(ctx context.Context, tenantID, _ string, sealed, aad []byte) ([]byte, error) {
	opened, err := k.keyring.Decrypt(ctx, tenantID, sealed, aad)
	if err != nil {
		return nil, err
	}
	return opened.Plaintext, nil
}

func newKeyringSealer(t *testing.T, tenants ...string) keyringSealer {
	t.Helper()
	dir := t.TempDir()
	for i, tenant := range tenants {
		if err := os.WriteFile(filepath.Join(dir, tenant), bytes.Repeat([]byte{byte(i + 1)}, dek.KeySize), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	keyring, err := dek.NewKeyring(&sealTestStores{stores: map[string]kvstore.KVStore{}}, dek.WithKeyDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := keyring.Close(); err != nil {
			t.Errorf("close keyring: %v", err)
		}
	})
	return keyringSealer{keyring}
}

// fixedSealer seals content keys under one fixed key and ignores the tenant,
// so only the segments can refuse another tenant.
type fixedSealer struct{ keyID string }

func fixedSealerKey() []byte { return bytes.Repeat([]byte{0x5a}, contentKeySize) }

func (f fixedSealer) sealContentKey(_ context.Context, _, _ string, contentKey, aad []byte) (string, []byte, error) {
	sealed, err := aesgcm.EncryptWithAAD(fixedSealerKey(), contentKey, aad)
	return f.keyID, sealed, err
}

func (fixedSealer) openContentKey(_ context.Context, _, _ string, sealed, aad []byte) ([]byte, error) {
	return aesgcm.DecryptWithAAD(fixedSealerKey(), sealed, aad)
}

const smallSegment = 16

var (
	testScope = sealScope{tenantID: "acme"}
	testKeys  = fixedSealer{keyID: "k#1"}
)

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	var seed [32]byte
	binary.BigEndian.PutUint64(seed[:], uint64(n))
	out := make([]byte, n)
	if _, err := rand.NewChaCha8(seed).Read(out); err != nil {
		t.Fatal(err)
	}
	return out
}

// sealSmall seals plain in segments of smallSegment bytes and returns the
// whole stream and its header.
func sealSmall(t *testing.T, scope sealScope, plain []byte) ([]byte, *sealHeader) {
	t.Helper()
	var out bytes.Buffer
	w, err := newSizedSealWriter(t.Context(), &out, testKeys, "", scope, smallSegment)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(plain); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	h, err := readSealHeader(bytes.NewReader(out.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	return out.Bytes(), h
}

func openAll(ctx context.Context, sealed []byte, keys contentKeySealer, scope sealScope) ([]byte, error) {
	r, err := newSealReader(ctx, bytes.NewReader(sealed), keys, scope)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}

// requireRefused checks that err is a *SealFormatError and that what was
// handed out before it is a prefix of plain no longer than authentic bytes.
func requireRefused(t *testing.T, got []byte, err error, plain []byte, authentic int) {
	t.Helper()
	var format *SealFormatError
	if !errors.As(err, &format) {
		t.Fatalf("error = %v, want *SealFormatError", err)
	}
	if len(got) > authentic || !bytes.HasPrefix(plain, got) {
		t.Fatalf("%d bytes handed out, want at most the %d authenticated ones", len(got), authentic)
	}
}

func TestSealRoundTrip(t *testing.T) {
	keys := newKeyringSealer(t, "acme")
	for _, size := range []int{0, 1, segmentSize - 1, segmentSize, segmentSize + 1, 2 * segmentSize, 3*segmentSize + 17} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			plain := randomBytes(t, size)
			var sealed bytes.Buffer
			w, err := newSealWriter(t.Context(), &sealed, keys, "", testScope)
			if err != nil {
				t.Fatal(err)
			}
			if sealed.Len() != 0 {
				t.Fatalf("%d bytes written before the first segment", sealed.Len())
			}
			// Writes that do not line up with the segments.
			for rest := plain; len(rest) > 0; {
				n := min(len(rest), 40_001)
				if got, err := w.Write(rest[:n]); err != nil || got != n {
					t.Fatalf("Write = %d, %v", got, err)
				}
				rest = rest[n:]
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if size > 16 && bytes.Contains(sealed.Bytes(), plain[:16]) {
				t.Fatal("the sealed stream holds plaintext")
			}

			h, err := readSealHeader(bytes.NewReader(sealed.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			if h.segmentSize != 64*1024 || h.keyID != "#1" {
				t.Fatalf("header = segment size %d, key id %q", h.segmentSize, h.keyID)
			}
			if got, err := h.plaintextSize(int64(sealed.Len())); err != nil || got != int64(size) {
				t.Fatalf("plaintextSize = %d, %v; want %d", got, err, size)
			}

			got, err := openAll(t.Context(), sealed.Bytes(), keys, testScope)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, plain) {
				t.Fatal("the stream read back differs from the one sealed")
			}
			// A source that returns its last bytes together with io.EOF, and
			// one that returns a byte at a time.
			for _, wrap := range []func(io.Reader) io.Reader{iotest.DataErrReader, iotest.HalfReader} {
				r, err := newSealReader(t.Context(), wrap(bytes.NewReader(sealed.Bytes())), keys, testScope)
				if err != nil {
					t.Fatal(err)
				}
				if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, plain) {
					t.Fatalf("read back through a wrapped source: %d bytes, %v", len(got), err)
				}
			}
		})
	}
}

// TestSealGoldenV1 reads a stream of format version 1 from its file. The bytes
// of the file never change: another format is another version and another file.
func TestSealGoldenV1(t *testing.T) {
	path := filepath.Join("testdata", "seal_v1.golden")
	scope := sealScope{tenantID: "tenant-golden", context: []byte{0, 0, 0, 7}}
	keys := fixedSealer{keyID: "golden#3"}
	plain := []byte("a golden object of three segments, 41 b.\n")

	var fresh bytes.Buffer
	w, err := newSizedSealWriter(t.Context(), &fresh, keys, "golden", scope, smallSegment)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(plain); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	golden, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && *updateGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, fresh.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		golden, err = os.ReadFile(path)
	}
	if err != nil {
		t.Fatal(err)
	}

	got, err := openAll(t.Context(), golden, keys, scope)
	if err != nil {
		t.Fatalf("the golden stream does not open: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("the golden stream reads %q", got)
	}
	// What precedes the sealed content key is fixed; the rest is random.
	header := "\x01" + "\x00\x00\x00\x10" + "\x00\x08golden#3" + "\x00\x3c"
	for name, stream := range map[string][]byte{"golden": golden, "fresh": fresh.Bytes()} {
		if !bytes.HasPrefix(stream, []byte(header)) {
			t.Errorf("the %s stream starts with %x, want %x", name, stream[:len(header)], header)
		}
		if want := len(header) + 60 + 3*segmentOverhead + len(plain); len(stream) != want {
			t.Errorf("the %s stream is %d bytes long, want %d", name, len(stream), want)
		}
	}
}

func TestSealRejectsTruncatedStream(t *testing.T) {
	for _, size := range []int{0, 3*smallSegment + 5, 3 * smallSegment} {
		plain := randomBytes(t, size)
		sealed, h := sealSmall(t, testScope, plain)
		for cut := range len(sealed) {
			got, err := openAll(t.Context(), sealed[:cut], testKeys, testScope)
			whole := max(0, cut-int(h.size())) / (smallSegment + segmentOverhead)
			requireRefused(t, got, err, plain, whole*smallSegment)
		}
		got, err := openAll(t.Context(), append(bytes.Clone(sealed), 0), testKeys, testScope)
		requireRefused(t, got, err, plain, size)
	}

	// The stream of a writer that was never closed is cut too.
	var out bytes.Buffer
	w, err := newSizedSealWriter(t.Context(), &out, testKeys, "", testScope, smallSegment)
	if err != nil {
		t.Fatal(err)
	}
	plain := randomBytes(t, 3*smallSegment)
	if _, err := w.Write(plain); err != nil {
		t.Fatal(err)
	}
	got, err := openAll(t.Context(), out.Bytes(), testKeys, testScope)
	requireRefused(t, got, err, plain, 2*smallSegment)
}

func TestSealRejectsReorderedSegment(t *testing.T) {
	const full = smallSegment + segmentOverhead
	plain := randomBytes(t, 4*smallSegment)
	sealed, h := sealSmall(t, testScope, plain)
	other, _ := sealSmall(t, testScope, plain)
	start := int(h.size())
	segment := func(stream []byte, n int) []byte { return stream[start+n*full : start+(n+1)*full] }

	for _, tc := range []struct {
		name      string
		segments  [][]byte
		authentic int
	}{
		{"swapped", [][]byte{segment(sealed, 0), segment(sealed, 2), segment(sealed, 1), segment(sealed, 3)}, 1},
		{"dropped", [][]byte{segment(sealed, 0), segment(sealed, 2), segment(sealed, 3)}, 1},
		{"repeated", [][]byte{segment(sealed, 0), segment(sealed, 0), segment(sealed, 1), segment(sealed, 2), segment(sealed, 3)}, 1},
		{"last moved forward", [][]byte{segment(sealed, 0), segment(sealed, 1), segment(sealed, 3)}, 2},
		{"from another stream", [][]byte{segment(sealed, 0), segment(other, 1), segment(sealed, 2), segment(sealed, 3)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := append(bytes.Clone(sealed[:start]), bytes.Join(tc.segments, nil)...)
			got, err := openAll(t.Context(), stream, testKeys, testScope)
			requireRefused(t, got, err, plain, tc.authentic*smallSegment)
		})
	}

	// No byte of the stream can change.
	for i := range sealed {
		changed := bytes.Clone(sealed)
		changed[i] ^= 1
		if got, err := openAll(t.Context(), changed, testKeys, testScope); err == nil || !bytes.HasPrefix(plain, got) {
			t.Fatalf("byte %d changed: %d bytes read, error %v", i, len(got), err)
		}
	}
}

func TestSealRejectsOtherTenantAAD(t *testing.T) {
	plain := randomBytes(t, 2*smallSegment)

	// The segments refuse on their own: testKeys opens any tenant's key.
	sealed, h := sealSmall(t, sealScope{tenantID: "acme", context: []byte{1}}, plain)
	for name, scope := range map[string]sealScope{
		"other tenant":                 {tenantID: "globex", context: []byte{1}},
		"other context":                {tenantID: "acme", context: []byte{2}},
		"no context":                   {tenantID: "acme"},
		"tenant and context run on":    {tenantID: "acme\x01"},
		"tenant that is only a prefix": {tenantID: "acm", context: []byte{1}},
	} {
		got, err := openAll(t.Context(), sealed, testKeys, scope)
		requireRefused(t, got, err, plain, 0)
		var auth *aesgcm.DecryptionError
		if !errors.As(err, &auth) {
			t.Errorf("%s: error = %v, want an authentication failure", name, err)
		}
	}

	// A header that names another key.
	renamed := *h
	renamed.keyID = "k#2"
	got, err := openAll(t.Context(), append(renamed.encode(), sealed[h.size():]...), testKeys, sealScope{tenantID: "acme", context: []byte{1}})
	requireRefused(t, got, err, plain, 0)

	// With a real keyring the content key is refused first, with its error.
	keys := newKeyringSealer(t, "acme", "globex")
	var out bytes.Buffer
	w, err := newSealWriter(t.Context(), &out, keys, "", testScope)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// The other tenant has a key of the same version.
	if _, err := keys.keyring.Rotate(t.Context(), "globex"); err != nil {
		t.Fatal(err)
	}
	if _, err := openAll(t.Context(), out.Bytes(), keys, sealScope{tenantID: "globex"}); !errors.Is(err, dek.ErrAuthenticationFailed) {
		t.Fatalf("error = %v, want dek.ErrAuthenticationFailed", err)
	}
}

func TestSealSegmentCap(t *testing.T) {
	newAt := func(next uint64) (*sealWriter, *bytes.Buffer) {
		var out bytes.Buffer
		w, err := newSizedSealWriter(t.Context(), &out, testKeys, "", testScope, smallSegment)
		if err != nil {
			t.Fatal(err)
		}
		w.next = next
		return w, &out
	}
	requireTooLong := func(err error) {
		t.Helper()
		var tooLong *StreamTooLongError
		if !errors.As(err, &tooLong) || tooLong.MaxBytes != smallSegment<<32 {
			t.Fatalf("error = %v, want *StreamTooLongError of %d bytes", err, uint64(smallSegment)<<32)
		}
	}

	// Segment 2^32-1 is the last one a content key seals.
	plain := randomBytes(t, 2*smallSegment)
	w, out := newAt(1<<32 - 2)
	if _, err := w.Write(plain); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := newSealReader(t.Context(), out, testKeys, testScope)
	if err != nil {
		t.Fatal(err)
	}
	r.next = 1<<32 - 2
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("read %d bytes, %v", len(got), err)
	}

	// One byte more is refused before any byte of the write is sealed, and
	// the stream cannot be completed after that.
	w, out = newAt(1<<32 - 2)
	n, err := w.Write(append(bytes.Clone(plain), 0))
	requireTooLong(err)
	if n != 0 || out.Len() != 0 {
		t.Fatalf("%d bytes accepted, %d written", n, out.Len())
	}
	_, err = w.Write([]byte{0})
	requireTooLong(err)
	requireTooLong(w.Close())
	if out.Len() != 0 {
		t.Fatalf("%d bytes written by Close", out.Len())
	}

	// The bytes the writer holds back count.
	w, _ = newAt(1<<32 - 1)
	if _, err := w.Write(plain[:smallSegment]); err != nil {
		t.Fatal(err)
	}
	_, err = w.Write([]byte{0})
	requireTooLong(err)

	// A reader stops at the same segment.
	sealed, h := sealSmall(t, testScope, plain)
	r, err = newSealReader(t.Context(), bytes.NewReader(sealed), testKeys, testScope)
	if err != nil {
		t.Fatal(err)
	}
	r.next = 1 << 32
	_, err = r.Read(make([]byte, 1))
	requireTooLong(err)
	_, err = h.plaintextSize(h.size() + (1<<32+1)*(smallSegment+segmentOverhead))
	requireTooLong(err)
}

func TestSealRangeReadsOnlyItsSegments(t *testing.T) {
	const full = smallSegment + segmentOverhead
	for _, size := range []int{4*smallSegment + 7, 4 * smallSegment, 5} {
		plain := randomBytes(t, size)
		sealed, h := sealSmall(t, testScope, plain)
		readRange := func(stream []byte, rg segmentRange) ([]byte, error) {
			section := io.NewSectionReader(bytes.NewReader(stream), rg.offset, rg.length)
			r, err := newSealRangeReader(t.Context(), h, rg, section, testKeys, testScope)
			if err != nil {
				t.Fatal(err)
			}
			return io.ReadAll(r)
		}
		for offset := range size {
			for length := 1; length <= size-offset+1; length++ {
				rg, ok := h.segmentsFor(int64(size), int64(offset), int64(length))
				if !ok {
					t.Fatalf("no segments for [%d,+%d) of %d", offset, length, size)
				}
				want := plain[offset:min(offset+length, size)]
				first := offset / smallSegment
				last := (offset + len(want) - 1) / smallSegment
				if start := int(h.size()) + first*full; rg.first != uint64(first) || rg.offset != int64(start) ||
					rg.length != int64(min((last-first+1)*full, len(sealed)-start)) {
					t.Fatalf("segments for [%d,+%d) = %+v", offset, length, rg)
				}

				// Every byte outside the segments is destroyed.
				only := make([]byte, len(sealed))
				copy(only[rg.offset:rg.offset+rg.length], sealed[rg.offset:])
				if got, err := readRange(only, rg); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("range [%d,+%d) of %d = %x, %v; want %x", offset, length, size, got, err, want)
				}

				// A change in the last segment of the range is refused.
				only[rg.offset+rg.length-1] ^= 1
				got, err := readRange(only, rg)
				requireRefused(t, got, err, want, (last-first)*smallSegment)

				// So is a source that ends early, or holds other segments.
				got, err = readRange(sealed[:rg.offset+rg.length-1], rg)
				requireRefused(t, got, err, want, (last-first)*smallSegment)
				got, err = readRange(sealed[:rg.offset+rg.length-1-(rg.length-1)%full], rg)
				requireRefused(t, got, err, want, (last-first)*smallSegment)
				if first < last {
					moved := rg
					moved.offset += full
					got, err = readRange(sealed, moved)
					requireRefused(t, got, err, want, 0)
				}
			}
		}
		for _, none := range [][2]int64{{-1, 5}, {0, 0}, {0, -1}, {int64(size), 1}} {
			if rg, ok := h.segmentsFor(int64(size), none[0], none[1]); ok {
				t.Errorf("segments for [%d,+%d) of %d = %+v, want none", none[0], none[1], size, rg)
			}
		}
	}

	// A size that is not the stream's own does not make a cut range whole.
	plain := randomBytes(t, smallSegment+3)
	sealed, h := sealSmall(t, testScope, plain)
	rg, _ := h.segmentsFor(smallSegment+9, 0, smallSegment+9)
	r, err := newSealRangeReader(t.Context(), h, rg, bytes.NewReader(sealed[h.size():]), testKeys, testScope)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	requireRefused(t, got, err, plain, smallSegment)

	_, err = newSealRangeReader(t.Context(), h, rg, bytes.NewReader(nil), failingSealer{err: errTest}, testScope)
	if !errors.Is(err, errTest) {
		t.Fatalf("error = %v, want the sealer's", err)
	}
}

// heapGrowth samples the heap as a stream passes and keeps its peak.
type heapGrowth struct {
	base, peak uint64
	sinceLast  int
}

func (h *heapGrowth) Write(p []byte) (int, error) {
	if h.sinceLast += len(p); h.sinceLast >= 1<<20 {
		h.sinceLast = 0
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		h.peak = max(h.peak, m.HeapAlloc)
	}
	return len(p), nil
}

func TestSealStreamHeapBounded(t *testing.T) {
	const size = 256 << 20
	keys := newKeyringSealer(t, "acme")
	source := func(sum io.Writer) io.Reader {
		return io.TeeReader(io.LimitReader(rand.NewChaCha8([32]byte{1}), size), sum)
	}

	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	heap := &heapGrowth{base: m.HeapAlloc}

	sent, received := sha256.New(), sha256.New()
	pr, pw := io.Pipe()
	go func() {
		w, err := newSealWriter(context.WithoutCancel(t.Context()), pw, keys, "", testScope)
		if err == nil {
			_, err = io.Copy(w, source(sent))
		}
		if err == nil {
			err = w.Close()
		}
		pw.CloseWithError(err)
	}()
	r, err := newSealReader(t.Context(), pr, keys, testScope)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.MultiWriter(received, heap), r)
	if err != nil || n != size {
		t.Fatalf("read %d bytes, %v", n, err)
	}
	if !bytes.Equal(sent.Sum(nil), received.Sum(nil)) {
		t.Fatal("the stream read back differs from the one sealed")
	}
	if heap.peak == 0 {
		t.Fatal("the heap was never sampled")
	}
	if heap.peak > heap.base+32<<20 {
		t.Fatalf("the heap grew from %d to %d bytes", heap.base, heap.peak)
	}
}

func TestSealHeaderRefusals(t *testing.T) {
	valid := sealHeader{segmentSize: smallSegment, keyID: "k#1", sealedKey: []byte("sealed")}
	for name, tc := range map[string]struct {
		header []byte
		reason string
	}{
		"empty":          {nil, "cut short"},
		"version 0":      {append([]byte{0}, valid.encode()[1:]...), "format version 0"},
		"version 2":      {append([]byte{2}, valid.encode()[1:]...), "format version 2"},
		"segment of 0":   {(&sealHeader{keyID: "k#1", sealedKey: []byte("s")}).encode(), "segment size 0"},
		"huge segment":   {(&sealHeader{segmentSize: segmentSize + 1, keyID: "k#1", sealedKey: []byte("s")}).encode(), "segment size 65537"},
		"no key id":      {(&sealHeader{segmentSize: 1, sealedKey: []byte("s")}).encode(), "key id length 0"},
		"long key id":    {(&sealHeader{segmentSize: 1, keyID: strings.Repeat("k", 256), sealedKey: []byte("s")}).encode(), "key id length 256"},
		"no content key": {(&sealHeader{segmentSize: 1, keyID: "k#1"}).encode(), "content key length 0"},
	} {
		_, err := newSealReader(t.Context(), bytes.NewReader(tc.header), testKeys, testScope)
		var format *SealFormatError
		if !errors.As(err, &format) || !strings.Contains(format.Error(), tc.reason) {
			t.Errorf("%s: error = %v, want %q", name, err, tc.reason)
		}
	}

	for _, sealedSize := range []int64{0, valid.size() - 1, valid.size() + segmentOverhead - 1,
		valid.size() + smallSegment + segmentOverhead + 1, valid.size() + smallSegment + 2*segmentOverhead} {
		_, err := valid.plaintextSize(sealedSize)
		var format *SealFormatError
		if !errors.As(err, &format) {
			t.Errorf("plaintextSize(%d): error = %v, want *SealFormatError", sealedSize, err)
		}
	}
}

var errTest = errors.New("test failure")

// failingSealer returns what it was given.
type failingSealer struct {
	keyID       string
	sealed, key []byte
	err         error
}

func (f failingSealer) sealContentKey(context.Context, string, string, []byte, []byte) (string, []byte, error) {
	return f.keyID, f.sealed, f.err
}

func (f failingSealer) openContentKey(context.Context, string, string, []byte, []byte) ([]byte, error) {
	return bytes.Clone(f.key), f.err
}

// failingWriter accepts limit bytes and then fails, or writes short when err
// is nil.
type failingWriter struct {
	limit int
	err   error
}

func (f *failingWriter) Write(p []byte) (int, error) {
	n := min(len(p), f.limit)
	f.limit -= n
	if n < len(p) {
		return n, f.err
	}
	return n, nil
}

func TestSealWriterFailures(t *testing.T) {
	var format *SealFormatError
	for name, keys := range map[string]failingSealer{
		"no key id":  {sealed: []byte("s")},
		"no key":     {keyID: "k#1"},
		"long key":   {keyID: "k#1", sealed: make([]byte, 1<<16)},
		"long keyid": {keyID: strings.Repeat("k", 256), sealed: []byte("s")},
	} {
		if _, err := newSealWriter(t.Context(), io.Discard, keys, "", testScope); !errors.As(err, &format) {
			t.Errorf("%s: error = %v, want *SealFormatError", name, err)
		}
	}
	if _, err := newSealWriter(t.Context(), io.Discard, failingSealer{err: errTest}, "", testScope); !errors.Is(err, errTest) {
		t.Errorf("error = %v, want the sealer's", err)
	}

	sealed, h := sealSmall(t, testScope, make([]byte, 3*smallSegment))
	for limit := range len(sealed) {
		for _, tc := range []struct{ fail, want error }{{errTest, errTest}, {nil, io.ErrShortWrite}} {
			w, err := newSizedSealWriter(t.Context(), &failingWriter{limit: limit, err: tc.fail}, testKeys, "", testScope, smallSegment)
			if err != nil {
				t.Fatal(err)
			}
			// The first two segments are sealed by Write, the last by Close.
			_, err = w.Write(make([]byte, 3*smallSegment))
			if inWrite := limit < int(h.size())+2*(smallSegment+segmentOverhead); inWrite != errors.Is(err, tc.want) {
				t.Fatalf("limit %d: Write error = %v", limit, err)
			}
			for range 2 {
				if err := w.Close(); !errors.Is(err, tc.want) {
					t.Fatalf("limit %d: Close error = %v, want %v", limit, err, tc.want)
				}
			}
		}
	}

	w, err := newSealWriter(t.Context(), io.Discard, testKeys, "", testScope)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Write([]byte{0}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Write after Close: error = %v", err)
	}
}

func TestSealReaderFailures(t *testing.T) {
	plain := randomBytes(t, 3*smallSegment)
	sealed, _ := sealSmall(t, testScope, plain)

	// A source that fails is not a stream that ended, wherever it fails.
	for cut := range len(sealed) + 1 {
		for _, fail := range []error{errTest, fmt.Errorf("connection lost: %w", io.EOF)} {
			src := io.MultiReader(bytes.NewReader(sealed[:cut]), iotest.ErrReader(fail))
			r, err := newSealReader(t.Context(), src, testKeys, testScope)
			var got []byte
			if err == nil {
				got, err = io.ReadAll(r)
			}
			if err == nil || err.Error() != fail.Error() || !bytes.HasPrefix(plain, got) {
				t.Fatalf("source failed at %d: %d bytes read, error %v", cut, len(got), err)
			}
		}
	}

	var format *SealFormatError
	if _, err := newSealReader(t.Context(), bytes.NewReader(sealed), failingSealer{key: []byte("short")}, testScope); !errors.As(err, &format) {
		t.Errorf("short content key: error = %v, want *SealFormatError", err)
	}

	r, err := newSealReader(t.Context(), bytes.NewReader(sealed), testKeys, testScope)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := r.Read(nil); n != 0 || err != nil {
		t.Errorf("Read(nil) = %d, %v", n, err)
	}

	// A last segment with no byte is refused unless it is the only one.
	key := bytes.Repeat([]byte{1}, contentKeySize)
	h := sealHeader{segmentSize: smallSegment, keyID: "k#1", sealedKey: []byte("s")}
	c := segmentCipher{key: key, keyID: h.keyID, scope: testScope}
	stream := h.encode()
	for n, part := range [][]byte{plain[:smallSegment], nil} {
		segment, err := c.seal(uint64(n), n == 1, part)
		if err != nil {
			t.Fatal(err)
		}
		stream = append(stream, segment...)
	}
	got, err := openAll(t.Context(), stream, failingSealer{key: key}, testScope)
	requireRefused(t, got, err, plain, smallSegment)
}
