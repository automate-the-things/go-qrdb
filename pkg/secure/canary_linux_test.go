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

//go:build linux

package secure

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// TestCanary_SecretNeverOnHeap generates a 64-byte random needle, stashes
// it in a Secret, forces two GC cycles, and then scans every writable
// region of /proc/self/mem for the needle. The assertion is that the
// plaintext needle is NOT found anywhere except inside expected
// (excluded by address) and the scanner's own read buffer (excluded
// by address). After destroying the Secret, a second scan confirms the
// needle is still not found. expected is retained across both scans so
// the scanner has something to search for.
//
// This is the gold-standard zero-on-heap guarantee. It runs under Linux
// only because /proc/self/mem is Linux-specific.
func TestCanary_SecretNeverOnHeap(t *testing.T) {
	raw := newNeedle(t)

	// expected is our reference copy — the only legitimate plaintext
	// copy of the needle. We record its address range so the scanner
	// can exclude self-matches.
	expected := heapCopy(raw)
	// #nosec G103 -- the address is recorded only to exclude this reference copy from the memory scan; it is never dereferenced.
	exStart := uintptr(unsafe.Pointer(&expected[0]))
	exLen := uintptr(len(expected))

	sec, err := NewSecret(context.Background(), raw)
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	// Encourage reclamation of transient plaintext allocations in the
	// Go heap; the memguard enclave lives outside it.
	runtime.GC()
	runtime.GC()

	hits, scanErr := scanSelfMemFor(expected, exStart, exLen)
	if scanErr != nil {
		if isMemAccessDenied(scanErr) {
			t.Skipf("/proc/self/mem not accessible: %v", scanErr)
		}
		t.Fatalf("scan /proc/self/mem: %v", scanErr)
	}
	if len(hits) != 0 {
		t.Fatalf("needle found on heap while Secret is live: %v", hits)
	}

	// Destroy the Secret and rescan.
	sec.Destroy()
	runtime.GC()
	runtime.GC()

	hits, scanErr = scanSelfMemFor(expected, exStart, exLen)
	if scanErr != nil {
		if isMemAccessDenied(scanErr) {
			t.Skipf("/proc/self/mem not accessible post-destroy: %v", scanErr)
		}
		t.Fatalf("scan /proc/self/mem post-destroy: %v", scanErr)
	}
	if len(hits) != 0 {
		t.Fatalf("needle found on heap after Destroy: %v", hits)
	}

	Wipe(expected)
}

// TestCanary_ScannerFindsPlantedNeedleOnly leaves a needle on the heap and
// scans twice. Each scan reports that copy, so the scanner still detects a
// leak, and nothing else, so the first scan leaves no copy for the second
// to find.
func TestCanary_ScannerFindsPlantedNeedleOnly(t *testing.T) {
	expected := newNeedle(t)
	defer Wipe(expected)
	// #nosec G103 -- the address is recorded only to exclude this reference copy from the memory scan; it is never dereferenced.
	exStart := uintptr(unsafe.Pointer(&expected[0]))
	exLen := uintptr(len(expected))

	planted := heapCopy(expected)
	defer Wipe(planted)
	want := fmt.Sprintf(" va=%p ", &planted[0])

	for scan := 1; scan <= 2; scan++ {
		hits, err := scanSelfMemFor(expected, exStart, exLen)
		if err != nil {
			if isMemAccessDenied(err) {
				t.Skipf("/proc/self/mem not accessible: %v", err)
			}
			t.Fatalf("scan %d: %v", scan, err)
		}
		if len(hits) != 1 || !strings.Contains(hits[0], want) {
			t.Fatalf("scan %d: hits = %v, want only the planted copy at%s", scan, hits, want)
		}
	}
}

// memReaderAt serves data as the memory from base on; a read that reaches
// past the end of data returns the bytes there are and err.
type memReaderAt struct {
	base int64
	data []byte
	err  error
}

func (m memReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n := copy(p, m.data[off-m.base:])
	if n < len(p) {
		return n, m.err
	}
	return n, nil
}

// TestCanary_ScanRegion checks that scanRegion finds a needle within one read
// and across two, and wipes its buffer also when a read fails part way.
func TestCanary_ScanRegion(t *testing.T) {
	const (
		base  = 0x1000
		chunk = 64
		size  = 4 * chunk
	)
	needle := []byte("canary-needle")
	errRead := errors.New("input/output error")
	for _, tc := range []struct {
		name     string
		at       int // offset of the needle in the region
		readable int // bytes of the region that can be read
		err      error
	}{
		{name: "first read", at: 0, readable: size},
		{name: "across two reads", at: chunk - 5, readable: size},
		{name: "end of region", at: size - len(needle), readable: size},
		{name: "short read", at: 5, readable: chunk / 2, err: io.EOF},
		{name: "read fails part way", at: 5, readable: chunk / 2, err: errRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := make([]byte, size)
			copy(data[tc.at:], needle)
			mem := memReaderAt{base: base, data: data[:tc.readable], err: tc.err}
			buf := bytes.Repeat([]byte{0xff}, chunk)

			vas, err := scanRegion(mem, memRegion{start: base, end: base + size}, needle, buf)

			var wantErr error
			if tc.err == errRead {
				wantErr = errRead
			}
			if !errors.Is(err, wantErr) {
				t.Errorf("err = %v, want %v", err, wantErr)
			}
			if want := uint64(base + tc.at); len(vas) != 1 || vas[0] != want {
				t.Errorf("matches = %#x, want one at %#x", vas, want)
			}
			if !bytes.Equal(buf, make([]byte, chunk)) {
				t.Error("read buffer still holds region bytes after the scan")
			}
		})
	}
}

// TestCanary_SkipRegionKeepsHeap checks that the size cap never leaves the Go
// heap out of a scan.
func TestCanary_SkipRegionKeepsHeap(t *testing.T) {
	const start, end = 0x1000, 0x1000 + maxScanRegion + 1
	for _, tc := range []struct {
		name     string
		region   memRegion
		heapAddr uint64
		want     bool
	}{
		{name: "large named heap", region: memRegion{start: start, end: end, path: "[anon: Go: heap]"}},
		{name: "large unnamed heap", region: memRegion{start: start, end: end}, heapAddr: end - 1},
		{name: "large other mapping", region: memRegion{start: start, end: end}, heapAddr: end, want: true},
		{name: "small other mapping", region: memRegion{start: start, end: end - 1}},
		{name: "vdso", region: memRegion{start: start, end: 2 * start, path: "[vdso]"}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := skipRegion(tc.region, tc.heapAddr); got != tc.want {
				t.Errorf("skipRegion = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestCanary_ScanMustReachReference checks that a scan which never comes
// across the reference copy is an error, not a clean result.
func TestCanary_ScanMustReachReference(t *testing.T) {
	needle := newNeedle(t)
	defer Wipe(needle)
	_, err := scanSelfMemFor(needle, 0, 0)
	if isMemAccessDenied(err) {
		t.Skipf("/proc/self/mem not accessible: %v", err)
	}
	if !errors.Is(err, errReferenceNotSeen) {
		t.Fatalf("err = %v, want %v", err, errReferenceNotSeen)
	}
}

// newNeedle returns 64 random bytes on the heap. Bytes on a goroutine's stack
// move when the stack grows, and leave a copy behind in the old stack.
//
// The needle is not what rand.Read wrote, but a value made from it one byte
// at a time. Bulk copies and generators leave their last 64 bytes in vector
// registers, and a preemption signal saves those to the thread's signal
// stack, where the scan would find a copy the test itself had made.
//
//go:noinline
func newNeedle(t *testing.T) []byte {
	t.Helper()
	b := make([]byte, 64)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	for i := range b {
		b[i] ^= 0xa5
	}
	return b
}

// heapCopy returns a copy of b on the heap, made one byte at a time, for the
// reasons newNeedle gives.
//
//go:noinline
func heapCopy(b []byte) []byte {
	c := make([]byte, len(b))
	for i := range b {
		c[i] = b[i]
	}
	return c
}

// memRegion describes a mapping from /proc/self/maps.
type memRegion struct {
	start, end uint64
	path       string
	perms      string
}

// errReferenceNotSeen reports a scan that did not read the memory under test.
var errReferenceNotSeen = errors.New("scan did not reach the reference copy on the heap")

// scanSelfMemFor reads every writable region of the current process's
// memory and returns (region, offset) tuples where needle appears. It
// excludes:
//   - Any match entirely inside [excludeAddr, excludeAddr+excludeLen)
//     (the caller's reference copy).
//   - Any match entirely inside the scanner's own read buffer.
//
// The read buffer is one small mapping outside the Go heap, wiped and
// unmapped before the return. A buffer on the heap would leave copies of
// the needle in freed memory, and would grow the heap that is scanned.
//
// An empty return means the needle is not present outside those ranges. A
// scan that does not come across the caller's reference copy has not read
// the heap, and returns an error.
func scanSelfMemFor(needle []byte, excludeAddr, excludeLen uintptr) (hits []string, err error) {
	buf, err := unix.Mmap(-1, 0, scanChunk, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return nil, fmt.Errorf("map scan buffer: %w", err)
	}
	defer func() { err = errors.Join(err, unix.Munmap(buf)) }()

	regions, err := readSelfMaps()
	if err != nil {
		return nil, err
	}

	f, err := os.Open("/proc/self/mem")
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	// #nosec G103 -- the address is recorded only to exclude the scanner's own buffer from the matches; it is never dereferenced.
	bufAddr := uint64(uintptr(unsafe.Pointer(&buf[0])))
	exStart, exEnd := uint64(excludeAddr), uint64(excludeAddr+excludeLen)
	nLen := uint64(len(needle))

	var readErrs error
	sawReference := false
	for _, r := range regions {
		if skipRegion(r, exStart) {
			continue
		}
		vas, readErr := scanRegion(f, r, needle, buf)
		if readErr != nil {
			// Some regions (I/O mappings) reject reads.
			readErrs = errors.Join(readErrs, fmt.Errorf("read %s at 0x%x: %w", r.path, r.start, readErr))
		}
		for _, va := range vas {
			switch {
			case va >= exStart && va+nLen <= exEnd:
				sawReference = true
			case va >= bufAddr && va+nLen <= bufAddr+scanChunk:
			default:
				hits = append(hits, fmt.Sprintf("%s @ va=0x%x off=%d", r.path, va, va-r.start))
			}
		}
	}
	if !sawReference {
		return hits, errors.Join(errReferenceNotSeen, readErrs)
	}
	return hits, nil
}

// skipRegion reports whether the scan leaves out region r. It never leaves
// out the Go heap, whatever its size: that is the memory under test. A kernel
// that does not name anonymous mappings shows the heap by the reference copy
// at heapAddr.
func skipRegion(r memRegion, heapAddr uint64) bool {
	switch r.path {
	case "[vvar]", "[vsyscall]", "[vdso]":
		return true
	case "[anon: Go: heap]":
		return false
	}
	return r.end-r.start > maxScanRegion && (heapAddr < r.start || heapAddr >= r.end)
}

// scanRegion reads region r from mem through buf and returns the address of
// every match of needle. Successive reads overlap, so a match across two of
// them is found. A failed read ends the scan of the region, after the bytes
// it did return. buf must be longer than needle; it is wiped on every return.
func scanRegion(mem io.ReaderAt, r memRegion, needle, buf []byte) ([]uint64, error) {
	defer Wipe(buf)
	var vas []uint64
	for at := r.start; at < r.end; {
		chunk := buf[:min(uint64(len(buf)), r.end-at)]
		n, err := mem.ReadAt(chunk, int64(at))
		for start := 0; ; {
			rel := bytes.Index(chunk[start:n], needle)
			if rel < 0 {
				break
			}
			vas = append(vas, at+uint64(start+rel))
			start += rel + 1
		}
		if err != nil && err != io.EOF {
			return vas, err
		}
		if n < len(chunk) || at+uint64(n) == r.end {
			break
		}
		at += uint64(n - len(needle) + 1)
	}
	return vas, nil
}

// scanChunk is the size of the scanner's read buffer.
const scanChunk = 1024 * 1024

// maxScanRegion leaves out anomalously large mappings other than the Go heap,
// such as the race detector's shadow memory.
const maxScanRegion = 256 * 1024 * 1024

// readSelfMaps parses /proc/self/maps, returning writable regions only.
func readSelfMaps() ([]memRegion, error) {
	f, err := os.Open("/proc/self/maps")
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var out []memRegion
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 256*1024), 1024*1024)
	for s.Scan() {
		line := s.Text()
		parts := strings.Fields(line)
		if len(parts) < 5 {
			continue
		}
		rangePart := parts[0]
		perms := parts[1]
		if !strings.Contains(perms, "w") {
			continue
		}
		dash := strings.IndexByte(rangePart, '-')
		if dash < 0 {
			continue
		}
		start, err := strconv.ParseUint(rangePart[:dash], 16, 64)
		if err != nil {
			continue
		}
		end, err := strconv.ParseUint(rangePart[dash+1:], 16, 64)
		if err != nil {
			continue
		}
		path := ""
		if len(parts) >= 6 {
			path = strings.Join(parts[5:], " ")
		}
		out = append(out, memRegion{start: start, end: end, path: path, perms: perms})
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// isMemAccessDenied reports whether err indicates a sandbox / yama
// ptrace denial on /proc/self/mem.
func isMemAccessDenied(err error) bool {
	if err == nil {
		return false
	}
	if os.IsPermission(err) {
		return true
	}
	return strings.Contains(err.Error(), "operation not permitted") ||
		strings.Contains(err.Error(), "permission denied")
}
