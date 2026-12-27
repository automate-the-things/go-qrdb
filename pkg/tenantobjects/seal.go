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

// Package tenantobjects stores a tenant's objects sealed under its own keys.
package tenantobjects

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// A sealed stream is a header followed by one or more segments. Integers are
// big-endian.
//
//	header:  version (1) | segment size (4) | key id length (2) | key id |
//	         sealed content key length (2) | sealed content key
//	segment: nonce (12) | ciphertext | tag (16)
//
// Every segment but the last holds exactly segment-size plaintext bytes. The
// last holds the rest, and is empty only when the whole stream is.
const (
	sealVersion byte = 1

	// segmentSize is the plaintext size of a segment, and the largest one a
	// header may name.
	segmentSize = 64 * 1024

	// segmentOverhead is the nonce and tag aesgcm adds to a segment.
	segmentOverhead = 12 + 16

	// maxSegments is how many segments one content key seals: the bound of
	// AES-GCM with random nonces.
	maxSegments uint64 = 1 << 32

	contentKeySize = 32
	maxKeyIDLen    = 255
)

// contentKeySealer seals and opens the content key of a stream under a
// tenant's key. An error it returns reaches the caller unchanged.
type contentKeySealer interface {
	// sealContentKey seals contentKey under the named key, or under the
	// default keyring when keyName is empty, and returns the id of the key.
	sealContentKey(ctx context.Context, tenantID, keyName string, contentKey, aad []byte) (keyID string, sealed []byte, err error)

	// openContentKey opens what sealContentKey returned with keyID. The caller
	// owns the key it returns and wipes it after use.
	openContentKey(ctx context.Context, tenantID, keyID string, sealed, aad []byte) ([]byte, error)
}

// sealScope is what a stream is bound to: it opens only under the same scope.
type sealScope struct {
	tenantID string
	// context is empty, or tells apart the streams that share a content key.
	context []byte
}

// sealHeader is the start of a sealed stream.
type sealHeader struct {
	segmentSize uint32
	keyID       string
	sealedKey   []byte
}

// contentKeyAAD binds the format version and the segment size to the sealed
// content key. The key id is bound by every segment.
func contentKeyAAD(segSize uint32) []byte {
	aad := append([]byte("tenantobjects content key"), sealVersion)
	return binary.BigEndian.AppendUint32(aad, segSize)
}

func (h *sealHeader) validate() error {
	switch {
	case h.segmentSize == 0 || h.segmentSize > segmentSize:
		return &SealFormatError{Reason: "segment size " + strconv.FormatUint(uint64(h.segmentSize), 10) + " is out of range"}
	case h.keyID == "" || len(h.keyID) > maxKeyIDLen:
		return &SealFormatError{Reason: "key id length " + strconv.Itoa(len(h.keyID)) + " is out of range"}
	case len(h.sealedKey) == 0 || len(h.sealedKey) > math.MaxUint16:
		return &SealFormatError{Reason: "sealed content key length " + strconv.Itoa(len(h.sealedKey)) + " is out of range"}
	}
	return nil
}

// size is the length of the encoded header.
func (h *sealHeader) size() int64 {
	return int64(1 + 4 + 2 + len(h.keyID) + 2 + len(h.sealedKey))
}

// encode returns the header's bytes; h must be valid.
func (h *sealHeader) encode() []byte {
	out := make([]byte, 0, h.size())
	out = append(out, sealVersion)
	out = binary.BigEndian.AppendUint32(out, h.segmentSize)
	out = binary.BigEndian.AppendUint16(out, uint16(len(h.keyID)))
	out = append(out, h.keyID...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(h.sealedKey)))
	return append(out, h.sealedKey...)
}

// readSealHeader reads the header and nothing after it.
func readSealHeader(src io.Reader) (*sealHeader, error) {
	// The version is checked before another byte is read: what follows it is
	// this version's layout.
	version := make([]byte, 1)
	if err := readHeaderPart(src, version); err != nil {
		return nil, err
	}
	if version[0] != sealVersion {
		return nil, &SealFormatError{Reason: "unknown format version " + strconv.Itoa(int(version[0]))}
	}
	fixed := make([]byte, 4+2)
	if err := readHeaderPart(src, fixed); err != nil {
		return nil, err
	}
	keyID := make([]byte, binary.BigEndian.Uint16(fixed[4:]))
	if err := readHeaderPart(src, keyID); err != nil {
		return nil, err
	}
	keyLen := make([]byte, 2)
	if err := readHeaderPart(src, keyLen); err != nil {
		return nil, err
	}
	sealedKey := make([]byte, binary.BigEndian.Uint16(keyLen))
	if err := readHeaderPart(src, sealedKey); err != nil {
		return nil, err
	}
	h := &sealHeader{
		segmentSize: binary.BigEndian.Uint32(fixed),
		keyID:       string(keyID),
		sealedKey:   sealedKey,
	}
	if err := h.validate(); err != nil {
		return nil, err
	}
	return h, nil
}

func readHeaderPart(src io.Reader, part []byte) error {
	_, err := io.ReadFull(src, part)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return &SealFormatError{Reason: "the header is cut short", Err: io.ErrUnexpectedEOF}
	}
	return err
}

// maxStreamBytes is the longest stream of segSize segments.
func maxStreamBytes(segSize int) uint64 { return maxSegments * uint64(segSize) }

// plaintextSize is the length of the stream whose sealed form, header
// included, is sealedSize bytes long.
func (h *sealHeader) plaintextSize(sealedSize int64) (int64, error) {
	body := sealedSize - h.size()
	seg := int64(h.segmentSize)
	full := seg + segmentOverhead
	if body < segmentOverhead {
		return 0, &SealFormatError{Reason: "the stream has no whole segment"}
	}
	segments := (body + full - 1) / full
	if uint64(segments) > maxSegments {
		return 0, &StreamTooLongError{MaxBytes: maxStreamBytes(int(seg))}
	}
	last := body - (segments-1)*full
	if last < segmentOverhead || (last == segmentOverhead && segments > 1) {
		return 0, &SealFormatError{Reason: "the stream does not end at the end of a segment"}
	}
	return body - segments*segmentOverhead, nil
}

// segmentRange names the segments that hold a byte range of a stream.
type segmentRange struct {
	// first is the number of the first segment.
	first uint64
	// offset and length are where the segments lie in the sealed stream.
	offset, length int64
	// skip is how many plaintext bytes of the first segment precede the range.
	skip int
	// size is the length of the range.
	size int64
	// toEnd is set when the segments include the last one of the stream.
	toEnd bool
}

// segmentsFor returns the segments of the range [offset, offset+length) of a
// stream of size plaintext bytes. A range that runs past the end stops there.
// It is false when the range holds no byte of the stream.
func (h *sealHeader) segmentsFor(size, offset, length int64) (segmentRange, bool) {
	if offset < 0 || length <= 0 || offset >= size {
		return segmentRange{}, false
	}
	length = min(length, size-offset)
	seg := int64(h.segmentSize)
	full := seg + segmentOverhead
	first := offset / seg
	last := (offset + length - 1) / seg
	r := segmentRange{
		first:  uint64(first),
		offset: h.size() + first*full,
		length: (last - first + 1) * full,
		skip:   int(offset - first*seg),
		size:   length,
		toEnd:  last == (size-1)/seg,
	}
	if r.toEnd {
		r.length = (last-first)*full + size - last*seg + segmentOverhead
	}
	return r, true
}

// segmentCipher seals and opens the segments of one stream.
type segmentCipher struct {
	key   []byte
	keyID string
	scope sealScope
}

// aad is the additional data of segment n: the format version, the tenant id,
// the key id, n, whether n is the last segment, and the context.
func (c *segmentCipher) aad(n uint64, last bool) []byte {
	aad := make([]byte, 0, 1+4+len(c.scope.tenantID)+4+len(c.keyID)+8+1+len(c.scope.context))
	aad = append(aad, sealVersion)
	aad = binary.BigEndian.AppendUint32(aad, uint32(len(c.scope.tenantID)))
	aad = append(aad, c.scope.tenantID...)
	aad = binary.BigEndian.AppendUint32(aad, uint32(len(c.keyID)))
	aad = append(aad, c.keyID...)
	aad = binary.BigEndian.AppendUint64(aad, n)
	if last {
		aad = append(aad, 1)
	} else {
		aad = append(aad, 0)
	}
	return append(aad, c.scope.context...)
}

func (c *segmentCipher) seal(n uint64, last bool, plain []byte) ([]byte, error) {
	return aesgcm.EncryptWithAAD(c.key, plain, c.aad(n, last))
}

func (c *segmentCipher) open(n uint64, last bool, sealed []byte) ([]byte, error) {
	plain, err := aesgcm.DecryptWithAAD(c.key, sealed, c.aad(n, last))
	if err != nil {
		return nil, &SealFormatError{Reason: "segment " + strconv.FormatUint(n, 10) + " does not authenticate", Err: err}
	}
	return plain, nil
}

// sealWriter seals what is written to it. It holds one segment in memory.
//
// Close seals the last segment, which marks the stream complete, so it is
// called only once the whole of the source was written. A writer that is
// dropped without Close leaves a stream no reader accepts.
type sealWriter struct {
	dst     io.Writer
	segment segmentCipher
	segSize int
	// header is what still precedes the next segment; nil once written.
	header []byte
	buf    []byte
	next   uint64
	closed bool
	err    error
}

// newSealWriter returns a writer that seals a stream to dst under a new
// content key. It writes nothing to dst itself.
func newSealWriter(ctx context.Context, dst io.Writer, keys contentKeySealer, keyName string, scope sealScope) (*sealWriter, error) {
	return newSizedSealWriter(ctx, dst, keys, keyName, scope, segmentSize)
}

func newSizedSealWriter(ctx context.Context, dst io.Writer, keys contentKeySealer, keyName string, scope sealScope, segSize uint32) (*sealWriter, error) {
	key, err := aesgcm.GenerateKey()
	if err != nil {
		return nil, err
	}
	keyID, sealedKey, err := keys.sealContentKey(ctx, scope.tenantID, keyName, key, contentKeyAAD(segSize))
	if err != nil {
		return nil, err
	}
	h := &sealHeader{segmentSize: segSize, keyID: keyID, sealedKey: sealedKey}
	if err := h.validate(); err != nil {
		return nil, err
	}
	return &sealWriter{
		dst:     dst,
		segment: segmentCipher{key: key, keyID: keyID, scope: scope},
		segSize: int(segSize),
		header:  h.encode(),
		buf:     make([]byte, 0, segSize),
	}, nil
}

// Write seals p. A write that would make the stream too long is refused whole.
func (w *sealWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	if w.err != nil {
		return 0, w.err
	}
	room := (maxSegments-w.next)*uint64(w.segSize) - uint64(len(w.buf))
	if uint64(len(p)) > room {
		return 0, w.fail(&StreamTooLongError{MaxBytes: maxStreamBytes(w.segSize)})
	}
	written := 0
	for written < len(p) {
		// A full segment is sealed only once a byte follows it: until then it
		// may be the last one.
		if len(w.buf) == w.segSize {
			if err := w.flush(false); err != nil {
				return written, err
			}
		}
		n := min(w.segSize-len(w.buf), len(p)-written)
		w.buf = append(w.buf, p[written:written+n]...)
		written += n
	}
	return written, nil
}

// Close seals the last segment. It does not close the destination.
func (w *sealWriter) Close() error {
	if w.closed {
		return nil
	}
	if w.err != nil {
		return w.err
	}
	if err := w.flush(true); err != nil {
		return err
	}
	w.closed = true
	secure.Wipe(w.segment.key)
	return nil
}

func (w *sealWriter) flush(last bool) error {
	sealed, err := w.segment.seal(w.next, last, w.buf)
	if err != nil {
		return w.fail(err)
	}
	if w.header != nil {
		if err := writeFull(w.dst, w.header); err != nil {
			return w.fail(err)
		}
		w.header = nil
	}
	if err := writeFull(w.dst, sealed); err != nil {
		return w.fail(err)
	}
	w.next++
	w.buf = w.buf[:0]
	return nil
}

// fail ends the writer: every later call returns err, so a stream that missed
// a byte is never completed.
func (w *sealWriter) fail(err error) error {
	w.err = err
	secure.Wipe(w.segment.key)
	return err
}

func writeFull(dst io.Writer, p []byte) error {
	n, err := dst.Write(p)
	if err == nil && n < len(p) {
		return io.ErrShortWrite
	}
	return err
}

// sealReader reads a sealed stream, or a range of it, back. It hands out only
// bytes of segments that authenticated, and returns io.EOF only when the
// stream's authenticated end, or the end of the range, was reached. It holds
// one segment in memory.
type sealReader struct {
	src     io.Reader
	segment segmentCipher
	segSize int
	// sealed holds one sealed segment and the byte after it, which shows that
	// the segment is not the last; have is how much of it is filled.
	sealed []byte
	have   int
	// plain is what was authenticated and not handed out yet.
	plain []byte
	next  uint64
	// window is the range that is read, or nil for the whole stream; left is
	// how much of it has not been opened.
	window *segmentRange
	left   int64
	err    error
}

// newSealReader returns a reader of the sealed stream src, which starts with
// its header.
func newSealReader(ctx context.Context, src io.Reader, keys contentKeySealer, scope sealScope) (*sealReader, error) {
	h, err := readSealHeader(src)
	if err != nil {
		return nil, err
	}
	return openSealReader(ctx, h, src, keys, scope)
}

// newSealRangeReader returns a reader of one range of the stream h starts. src
// holds the sealed bytes window names.
func newSealRangeReader(ctx context.Context, h *sealHeader, window segmentRange, src io.Reader, keys contentKeySealer, scope sealScope) (*sealReader, error) {
	r, err := openSealReader(ctx, h, src, keys, scope)
	if err != nil {
		return nil, err
	}
	r.next = window.first
	r.window = &window
	r.left = window.size
	return r, nil
}

func openSealReader(ctx context.Context, h *sealHeader, src io.Reader, keys contentKeySealer, scope sealScope) (*sealReader, error) {
	key, err := keys.openContentKey(ctx, scope.tenantID, h.keyID, h.sealedKey, contentKeyAAD(h.segmentSize))
	if err != nil {
		return nil, err
	}
	if len(key) != contentKeySize {
		return nil, &SealFormatError{Reason: "the content key is " + strconv.Itoa(len(key)) + " bytes long"}
	}
	return &sealReader{
		src:     src,
		segment: segmentCipher{key: key, keyID: h.keyID, scope: scope},
		segSize: int(h.segmentSize),
		sealed:  make([]byte, int(h.segmentSize)+segmentOverhead+1),
	}, nil
}

// Read hands out the next authenticated bytes.
func (r *sealReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.plain) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if err := r.openNext(); err != nil {
			r.stop(err)
		}
	}
	n := copy(p, r.plain)
	r.plain = r.plain[n:]
	return n, nil
}

// stop ends the reader: once plain is handed out, every call returns err.
func (r *sealReader) stop(err error) {
	r.err = err
	secure.Wipe(r.segment.key)
}

// openNext reads and opens one segment into plain.
func (r *sealReader) openNext() error {
	if r.next >= maxSegments {
		return &StreamTooLongError{MaxBytes: maxStreamBytes(r.segSize)}
	}
	atEnd, err := r.fill()
	if err != nil {
		return err
	}
	if r.have < segmentOverhead {
		return &SealFormatError{Reason: "the stream ends before its last segment", Err: io.ErrUnexpectedEOF}
	}
	full := r.segSize + segmentOverhead
	last := atEnd && (r.window == nil || r.window.toEnd)
	plain, err := r.segment.open(r.next, last, r.sealed[:min(r.have, full)])
	if err != nil {
		return err
	}
	if last && len(plain) == 0 && r.next > 0 {
		return &SealFormatError{Reason: "the last segment is empty"}
	}
	r.have = 0
	if !atEnd {
		r.sealed[0] = r.sealed[full]
		r.have = 1
	}
	r.next++
	if r.window != nil {
		return r.openedInWindow(plain, last)
	}
	r.plain = plain
	if last {
		r.stop(io.EOF)
	}
	return nil
}

// openedInWindow keeps the part of an opened segment that is in the range.
func (r *sealReader) openedInWindow(plain []byte, last bool) error {
	if r.next == r.window.first+1 {
		plain = plain[min(r.window.skip, len(plain)):]
	}
	if int64(len(plain)) >= r.left {
		r.plain = plain[:r.left]
		r.left = 0
		r.stop(io.EOF)
		return nil
	}
	if last {
		return &SealFormatError{Reason: "the stream ends before the range does", Err: io.ErrUnexpectedEOF}
	}
	r.plain = plain
	r.left -= int64(len(plain))
	return nil
}

// fill reads until sealed is full or the source ends, and reports whether it
// ended. Only a bare io.EOF ends a source: an error that wraps it is a failed
// read, and is returned as it is.
func (r *sealReader) fill() (atEnd bool, err error) {
	for r.have < len(r.sealed) {
		n, err := r.src.Read(r.sealed[r.have:])
		r.have += n
		if r.have == len(r.sealed) {
			break
		}
		if err == io.EOF {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
	return false, nil
}
