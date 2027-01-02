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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

const (
	headerMagic     = "QENC"
	headerVersion   = 2
	fixedHeaderSize = 64

	offMagic         = 0
	offVersion       = 4
	offFlags         = 5
	offHeaderSize    = 6
	offBlockSize     = 8
	offWrappedDEKLen = 12
	offReserved      = 16

	lenMagic    = 4
	lenReserved = 48

	maxWrappedDEKSize = 4096
	maxHeaderSize     = fixedHeaderSize + maxWrappedDEKSize

	// headerFlagFramed marks a file in the framed, seal-on-sync layout
	// used for append-and-sync files (Pebble WALs and MANIFESTs): each
	// block carries its plaintext length and is never rewritten once a
	// Sync made it durable. A file without the flag uses the fixed-size
	// block layout. See encfile.go.
	headerFlagFramed uint8 = 0x01

	// knownHeaderFlags is every flag bit this build understands.
	knownHeaderFlags = headerFlagFramed
)

var (
	// ErrInvalidHeader is returned when a file does not begin with a
	// valid encrypted-file header (wrong magic, malformed length
	// fields, or inconsistent metadata).
	ErrInvalidHeader = errors.New("encfs: invalid header")

	// ErrTruncatedHeader is returned when the file ends before the
	// header has been fully read.
	ErrTruncatedHeader = errors.New("encfs: truncated header")

	// ErrUnsupportedVersion is returned when the header carries a
	// version number this build does not understand.
	ErrUnsupportedVersion = errors.New("encfs: unsupported header version")

	// ErrNilBarrier is returned by header construction or parsing when
	// the caller passes a nil barrier reference.
	ErrNilBarrier = errors.New("encfs: barrier is nil")

	// ErrCorruptDEK is returned when what the barrier unwraps is too short
	// for a DEK of dekSize bytes with its flags and algorithm header,
	// indicating tampering or wrong-barrier mismatch.
	ErrCorruptDEK = errors.New("encfs: unwrapped DEK has unexpected length")
)

// header captures the parsed contents of an encrypted-file header,
// including the unwrapped DEK after a successful read. The marshaled
// representation matches the layout documented in encfs.go.
type header struct {
	Version    uint8
	Flags      uint8
	BlockSize  uint32
	Algorithms algorithmHeader
	WrappedDEK []byte
	DEK        [dekSize]byte
}

// algorithmHeader is the algorithm header of one file: the algorithms it
// names and its stored bytes, which every block's additional data starts with.
type algorithmHeader struct {
	algparams.Header
	stored []byte
}

// newAlgorithmHeader returns the algorithm header a new file carries for alg.
func newAlgorithmHeader(alg algparams.Header) (algorithmHeader, error) {
	stored, err := alg.MarshalBinary()
	if err != nil {
		return algorithmHeader{}, fmt.Errorf("encfs: %w", err)
	}
	if err := checkAlgorithmHeaderSize(len(stored)); err != nil {
		return algorithmHeader{}, err
	}
	return algorithmHeader{Header: alg, stored: stored}, nil
}

// checkAlgorithmHeaderSize refuses an algorithm header of n bytes that does
// not fit the reserved bytes. Identifiers are names, so its size varies.
func checkAlgorithmHeaderSize(n int) error {
	if n > lenReserved {
		return fmt.Errorf("%w: %w", ErrInvalidHeader, &algparams.MalformedHeaderError{
			Reason: strconv.Itoa(n) + " bytes do not fit the " + strconv.Itoa(lenReserved) + " bytes reserved for it",
		})
	}
	return nil
}

// readAlgorithmHeader reads the algorithm header at the start of the reserved
// bytes. It authenticates nothing: readHeader compares it with the copy sealed
// with the DEK. The bytes after it must be zero.
func readAlgorithmHeader(reserved []byte) (algorithmHeader, error) {
	alg, rest, err := algparams.Parse(reserved)
	var unsupported *algparams.UnsupportedAlgorithmError
	if errors.As(err, &unsupported) {
		return algorithmHeader{}, fmt.Errorf("encfs: %w", err)
	}
	if err != nil {
		return algorithmHeader{}, fmt.Errorf("%w: %w", ErrInvalidHeader, err)
	}
	for _, b := range rest {
		if b != 0 {
			return algorithmHeader{}, fmt.Errorf("%w: %w", ErrInvalidHeader, &algparams.MalformedHeaderError{
				Reason: "the reserved bytes after it are not zero",
			})
		}
	}
	return algorithmHeader{Header: alg, stored: bytes.Clone(reserved[:len(reserved)-len(rest)])}, nil
}

// newHeader generates a fresh per-file header by sampling a random DEK
// and wrapping it with the barrier. The returned header has DEK
// populated for immediate use by the caller.
func newHeader(barrier barrierKEK) (*header, error) {
	return newHeaderWithFlags(barrier, 0)
}

// newFramedHeader is newHeader for the framed, seal-on-sync layout. The
// layout flag is sealed with the DEK (see wrappedDEKPlaintext), so it is
// authenticated by the barrier and a flipped header byte refuses the open.
func newFramedHeader(barrier barrierKEK) (*header, error) {
	return newHeaderWithFlags(barrier, headerFlagFramed)
}

func newHeaderWithFlags(barrier barrierKEK, flags uint8) (*header, error) {
	if barrier == nil {
		return nil, ErrNilBarrier
	}
	alg, err := newAlgorithmHeader(algparams.Header{AEAD: algparams.AES256GCM})
	if err != nil {
		return nil, err
	}
	h := &header{
		Version:    headerVersion,
		Flags:      flags,
		BlockSize:  BlockSize,
		Algorithms: alg,
	}
	if _, err := rand.Read(h.DEK[:]); err != nil {
		return nil, err
	}
	wrapped, err := barrier.Encrypt(wrappedDEKPlaintext(h.DEK[:], flags, alg.stored))
	if err != nil {
		return nil, err
	}
	if len(wrapped) == 0 || len(wrapped) > maxWrappedDEKSize {
		return nil, ErrInvalidHeader
	}
	h.WrappedDEK = wrapped
	return h, nil
}

// wrappedDEKPlaintext is what the barrier seals into the header: the DEK, the
// flags byte, then the algorithm header. The header's own flags byte and
// algorithm header are plaintext, and the barrier takes no additional data;
// sealing a copy with the DEK makes both authentic. So a fixed-size log whose
// flag is flipped on is never read as an empty framed log (and overwritten),
// nor a framed log whose flag is flipped off as fixed-size blocks, and no
// block is opened under an algorithm other than the one it was sealed with.
func wrappedDEKPlaintext(dek []byte, flags uint8, algorithms []byte) []byte {
	out := make([]byte, 0, len(dek)+1+len(algorithms))
	out = append(out, dek...)
	out = append(out, flags)
	return append(out, algorithms...)
}

// HeaderLayoutMismatchError reports a header whose plaintext flags byte
// disagrees with the flags sealed with its DEK: the layout discriminator
// was altered after the file was created. The open is refused; it unwraps
// to ErrInvalidHeader.
type HeaderLayoutMismatchError struct {
	HeaderFlags uint8
	SealedFlags uint8
}

func (e *HeaderLayoutMismatchError) Error() string {
	return fmt.Sprintf("encfs: header flags %#02x disagree with the sealed flags %#02x", e.HeaderFlags, e.SealedFlags)
}

func (e *HeaderLayoutMismatchError) Unwrap() error { return ErrInvalidHeader }

// totalSize returns the on-disk size of the marshaled header in bytes.
func (h *header) totalSize() int {
	return fixedHeaderSize + len(h.WrappedDEK)
}

// framed reports whether the file uses the framed, seal-on-sync layout.
func (h *header) framed() bool {
	return h.Flags&headerFlagFramed != 0
}

// marshal returns the on-disk representation of the header.
func (h *header) marshal() []byte {
	buf := make([]byte, h.totalSize())
	copy(buf[offMagic:offMagic+lenMagic], headerMagic)
	buf[offVersion] = h.Version
	buf[offFlags] = h.Flags
	binary.LittleEndian.PutUint16(buf[offHeaderSize:], uint16(h.totalSize()))
	binary.LittleEndian.PutUint32(buf[offBlockSize:], h.BlockSize)
	binary.LittleEndian.PutUint32(buf[offWrappedDEKLen:], uint32(len(h.WrappedDEK)))
	// The algorithm header starts the reserved bytes and fits them
	// (newAlgorithmHeader); the rest are already zero from make.
	copy(buf[offReserved:offReserved+lenReserved], h.Algorithms.stored)
	copy(buf[fixedHeaderSize:], h.WrappedDEK)
	return buf
}

// readHeader reads and unwraps a header from r. The barrier must be
// unsealed; if sealed, the wrapping seal.ErrSealed is returned via the
// barrier's Decrypt call.
func readHeader(r io.Reader, barrier barrierKEK) (*header, error) {
	if barrier == nil {
		return nil, ErrNilBarrier
	}
	var fixed [fixedHeaderSize]byte
	if _, err := io.ReadFull(r, fixed[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrTruncatedHeader
		}
		return nil, err
	}
	if string(fixed[offMagic:offMagic+lenMagic]) != headerMagic {
		return nil, ErrInvalidHeader
	}
	if fixed[offVersion] != headerVersion {
		return nil, ErrUnsupportedVersion
	}
	if fixed[offFlags]&^knownHeaderFlags != 0 {
		return nil, ErrInvalidHeader
	}
	headerSize := int(binary.LittleEndian.Uint16(fixed[offHeaderSize:]))
	if headerSize < fixedHeaderSize || headerSize > maxHeaderSize {
		return nil, ErrInvalidHeader
	}
	wrappedLen := int(binary.LittleEndian.Uint32(fixed[offWrappedDEKLen:]))
	if wrappedLen <= 0 || wrappedLen > maxWrappedDEKSize {
		return nil, ErrInvalidHeader
	}
	if fixedHeaderSize+wrappedLen != headerSize {
		return nil, ErrInvalidHeader
	}
	blockSize := binary.LittleEndian.Uint32(fixed[offBlockSize:])
	if blockSize != BlockSize {
		// Future versions may carry a different block size on disk;
		// sizing arithmetic in this build assumes the constant.
		return nil, ErrInvalidHeader
	}
	alg, err := readAlgorithmHeader(fixed[offReserved : offReserved+lenReserved])
	if err != nil {
		return nil, err
	}
	h := &header{
		Version:    fixed[offVersion],
		Flags:      fixed[offFlags],
		BlockSize:  blockSize,
		Algorithms: alg,
		WrappedDEK: make([]byte, wrappedLen),
	}
	if _, err := io.ReadFull(r, h.WrappedDEK); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrTruncatedHeader
		}
		return nil, err
	}
	plaintext, err := barrier.Decrypt(h.WrappedDEK)
	if err != nil {
		return nil, err
	}
	if len(plaintext) <= dekSize+1 {
		// Shorter than the DEK, the flags and any algorithm header.
		return nil, ErrCorruptDEK
	}
	if sealedFlags := plaintext[dekSize]; sealedFlags != h.Flags {
		return nil, &HeaderLayoutMismatchError{HeaderFlags: h.Flags, SealedFlags: sealedFlags}
	}
	if !bytes.Equal(plaintext[dekSize+1:], h.Algorithms.stored) {
		return nil, fmt.Errorf("%w: %w", ErrInvalidHeader, &algparams.MalformedHeaderError{
			Reason: "it disagrees with the copy sealed with the DEK",
		})
	}
	copy(h.DEK[:], plaintext[:dekSize])
	return h, nil
}
