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

package keywrap

import (
	"bytes"
	"context"
	"crypto/cipher"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// SoftwareProviderID is the registered id of qrdb's built-in Provider.
const SoftwareProviderID = "software"

// softwareKeyLength is the exact length a software provider's key file
// must be. Not truncated, padded, or hashed to size: a key file of any
// other length is refused outright.
const softwareKeyLength = 32

// softwareKeyReadLimit bounds how many bytes a key file read ever consumes,
// regardless of the file's actual size: exactly one more than the valid
// length, so reading from an arbitrarily large (or infinite, e.g.
// /dev/zero) file costs the same constant, small amount of work as reading
// a correctly-sized one, and "too long" is distinguished from "exactly
// right" without ever learning how much too long.
const softwareKeyReadLimit = softwareKeyLength + 1

// wipeFn is secure.Wipe, indirected so a test can observe the one thing
// this provider must do with its in-memory key copy and cannot otherwise
// see -- the same device sdk/go/transport/embedded's own wipeFn is, for
// the same reason. Never swapped outside a test.
var wipeFn = secure.Wipe

// newAEAD builds the AEAD a wrapped key's header names, indirected so a test
// can force the construction-failure branch: readKeyFile only ever hands over
// a key of exactly 32 bytes, which the registered AEAD always takes. Never
// swapped outside a test.
var newAEAD = algparams.Header.NewAEAD

// SoftwareProvider is qrdb's built-in Provider: it wraps and unwraps with
// an operator-supplied 32-byte key read from a key file, using
// AES-256-GCM from the Go standard library.
//
// A wrapped key starts with an algorithm header (pkg/crypto/algparams) that
// names the AEAD. Unwrap builds the AEAD from the header it reads, and the
// header's bytes are the associated data, so a changed header fails
// authentication. There is no other form: a wrapped key without a header is
// refused.
//
// Every key file this provider ever opens lives directly inside ONE
// configured directory, opened once at construction as an *os.Root
// (NewSoftwareProvider) -- the same confinement discipline
// pkg/audit's trailDir holds for the compliance trail. keyRef is a bare
// file NAME inside that directory, never a path: it must not contain a
// path separator, and must not be "", "." or "..". A keyRef that fails
// that check, or that names something other than a regular, exactly
// 32-byte file, is refused with *KeyAccessError -- a single, detail-free
// error for every one of those causes, logged with full detail on the
// server only (see KeyAccessError's own doc comment for why: a caller of
// Wrap/Unwrap may be relaying a value a remote client chose, and this
// provider must not become a filesystem oracle for it).
//
// Every Wrap/Unwrap call reads the key file fresh, uses it, and zeroes its
// own in-memory copy (secure.Wipe) before returning -- the key is never
// cached across calls.
type SoftwareProvider struct {
	root   *os.Root
	dir    string // server-log detail only; never returned to a caller
	closed atomic.Bool
}

// Compile-time interface check.
var _ Provider = (*SoftwareProvider)(nil)

// NewSoftwareProvider returns a Provider whose key files live only inside
// keyDir, opened as an *os.Root. Returns *KeyDirectoryError when keyDir
// cannot be opened (missing, not a directory, no permission) -- a
// construction-time, operator-facing failure, distinct from the
// detail-free *KeyAccessError every Wrap/Unwrap failure returns.
func NewSoftwareProvider(keyDir string) (*SoftwareProvider, error) {
	root, err := os.OpenRoot(keyDir)
	if err != nil {
		return nil, &KeyDirectoryError{Dir: keyDir, Err: err}
	}
	return &SoftwareProvider{root: root, dir: keyDir}, nil
}

// ProviderID returns "software".
func (p *SoftwareProvider) ProviderID() string {
	return SoftwareProviderID
}

// Close releases the *os.Root this provider opened on its configured key
// directory. A caller that caches one SoftwareProvider instance across
// many Wrap/Unwrap calls (service.BackupService.resolveSoftwareProvider,
// rather than constructing a fresh instance -- and a fresh *os.Root --
// per call) should call this once, during its own shutdown, so the
// directory handle does not outlive the provider holding it.
func (p *SoftwareProvider) Close() error {
	p.closed.Store(true)
	return p.root.Close()
}

// Wrap encrypts dek with AES-256-GCM under the 32-byte key named by keyRef
// (a bare file name inside this provider's configured key directory) and
// returns header || nonce (12) || ciphertext || tag (16). The AEAD draws its
// own nonce: SP 800-38D requires the module to own IV generation, and
// GODEBUG=fips140=only refuses any construction that lets the caller supply
// one.
func (p *SoftwareProvider) Wrap(ctx context.Context, keyRef string, dek []byte) ([]byte, error) {
	h := algparams.Header{AEAD: algparams.AES256GCM}
	header, err := h.MarshalBinary()
	if err != nil {
		return nil, &WrapFailedError{Err: err}
	}
	aead, key, err := p.aead(keyRef, h)
	if err != nil {
		return nil, err
	}
	defer wipeFn(key)

	// The nonce argument must be empty: the AEAD generates and prepends it.
	// The header is cloned because dst and the associated data may not overlap.
	return aead.Seal(bytes.Clone(header), nil, dek, header), nil
}

// Unwrap decrypts wrapped, exactly what Wrap returned, under the 32-byte key
// named by keyRef and with the AEAD its header names. A header that is
// missing or malformed, or that names no AEAD or an algorithm this build does
// not have or allow, is refused with the typed error of pkg/crypto/algparams
// before the key file is read.
// Returns *UnwrapFailedError when authentication fails -- the wrong key,
// wrapped was tampered with, or it is shorter than the nonce+tag overhead --
// and *KeyAccessError when keyRef itself could not be resolved to a usable
// key file.
func (p *SoftwareProvider) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	h, sealed, err := algparams.Parse(wrapped)
	if err != nil {
		return nil, err
	}
	if h.AEAD == "" {
		// Valid for another construction, not for a wrapped key.
		return nil, &algparams.UnsupportedAlgorithmError{Use: "AEAD"}
	}
	aead, key, err := p.aead(keyRef, h)
	if err != nil {
		return nil, err
	}
	defer wipeFn(key)

	// The nonce argument must be empty: the AEAD reads the nonce back off
	// the front of sealed itself, including the short-input check.
	dek, err := aead.Open(nil, nil, sealed, wrapped[:len(wrapped)-len(sealed)])
	if err != nil {
		return nil, &UnwrapFailedError{}
	}
	return dek, nil
}

// aead reads and validates the key file named by keyRef and returns the AEAD h
// names over it, along with the raw key bytes so the caller can wipe them
// once done. The returned AEAD does not retain a reference to key.
func (p *SoftwareProvider) aead(keyRef string, h algparams.Header) (cipher.AEAD, []byte, error) {
	// A Wrap/Unwrap call reaching an already-Closed provider is a
	// lifecycle error in the CALLER (something held this instance past
	// its owner's Close), not a key-reference problem -- returning a
	// typed *ProviderClosedError here means that caller's log line says
	// so, rather than this falling through to readKeyFile, failing on
	// the now-closed *os.Root with an OS-level error, and getting folded
	// into the same detail-free *KeyAccessError every unrelated key
	// lookup failure already uses (go-qrdb security review,
	// backup-encrypt-default round 4).
	if p.closed.Load() {
		return nil, nil, &ProviderClosedError{ProviderID: SoftwareProviderID}
	}
	key, err := p.readKeyFile(keyRef)
	if err != nil {
		return nil, nil, err
	}
	aead, err := newAEAD(h, key)
	if err != nil {
		wipeFn(key)
		slog.Error("keywrap: constructing the AEAD cipher over an otherwise-valid key failed",
			"dir", p.dir, "error", err)
		return nil, nil, &WrapFailedError{Err: err}
	}
	return aead, key, nil
}

// validKeyRefName reports whether keyRef is an acceptable bare file name:
// non-empty, not "." or "..", and free of any path separator. os.Root
// itself already refuses a name that would escape the root, but this
// check rejects the attempt before ever asking the filesystem, and gives
// every rejection reason (a separator, "..", or an outright escape) the
// identical, detail-free KeyAccessError.
func validKeyRefName(keyRef string) bool {
	if keyRef == "" || keyRef == "." || keyRef == ".." {
		return false
	}
	return !strings.ContainsAny(keyRef, `/\`)
}

// readKeyFile opens keyRef inside this provider's confined key directory
// and returns its contents, refusing with *KeyAccessError -- carrying no
// detail of its own -- unless keyRef is a bare name resolving to a
// regular, exactly 32-byte file. Every rejection reason is logged via slog
// with full detail (the directory, the rejected name, the underlying OS
// error or the file's mode) on the server only; see KeyAccessError's own
// doc comment for why none of that crosses into the returned error.
//
// The read is capped at softwareKeyReadLimit bytes regardless of the
// file's actual size, so a key reference naming an arbitrarily large (or
// infinite, e.g. /dev/zero) file costs the same bounded amount of work as
// a correctly-sized one -- never a denial-of-service lever.
func (p *SoftwareProvider) readKeyFile(keyRef string) ([]byte, error) {
	if !validKeyRefName(keyRef) {
		slog.Error("keywrap: rejected key reference naming something other than a bare file name",
			"dir", p.dir, "key_ref", keyRef)
		return nil, &KeyAccessError{}
	}

	// Open with O_NONBLOCK, via the Root, rather than Stat-then-Open: a
	// Stat followed by a separate Open is a TOCTOU window (the name
	// could be replaced by a FIFO between the two calls), and plain
	// os.Open on a FIFO blocks until some other process opens the write
	// end -- a key reference naming a named pipe planted inside the
	// confined key directory would otherwise hang this call, and every
	// caller waiting on it, indefinitely. O_NONBLOCK makes the open
	// itself return immediately regardless of a FIFO's writer (POSIX);
	// it is a no-op on a regular file, so the only change on the
	// common path is removing the earlier, separate Stat call.
	f, err := p.root.OpenFile(keyRef, os.O_RDONLY|openNonBlockFlag, 0)
	if err != nil {
		slog.Error("keywrap: key file open failed",
			"dir", p.dir, "key_ref", keyRef, "error", err)
		return nil, &KeyAccessError{}
	}
	defer func() { _ = f.Close() }()

	// Fstat the OPENED file descriptor -- not a pre-open Stat of the
	// name, which names, and therefore confirms, nothing about what
	// Open actually returned: this is the authoritative check against
	// the exact object bytes are about to be read from, with no window
	// for it to be swapped out from under the check.
	info, err := f.Stat()
	if err != nil {
		slog.Error("keywrap: key file stat failed",
			"dir", p.dir, "key_ref", keyRef, "error", err)
		return nil, &KeyAccessError{}
	}
	if !info.Mode().IsRegular() {
		slog.Error("keywrap: key reference does not name a regular file",
			"dir", p.dir, "key_ref", keyRef, "mode", info.Mode().String())
		return nil, &KeyAccessError{}
	}

	data, err := io.ReadAll(io.LimitReader(f, softwareKeyReadLimit))
	if err != nil {
		wipeFn(data)
		slog.Error("keywrap: key file read failed",
			"dir", p.dir, "key_ref", keyRef, "error", err)
		return nil, &KeyAccessError{}
	}
	if len(data) != softwareKeyLength {
		wipeFn(data)
		slog.Error("keywrap: key file is not exactly 32 bytes",
			"dir", p.dir, "key_ref", keyRef, "read_at_least", len(data))
		return nil, &KeyAccessError{}
	}
	return data, nil
}
