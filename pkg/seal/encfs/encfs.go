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

// Package encfs provides an encrypting filesys.FS that transparently
// protects all on-disk file contents using a seal.StorageBarrier as the
// key-encryption-key. Pebble writes through it by way of the vfs.FS
// adapter in pkg/storage/pebble; the file backend and the vector
// checkpoint writer use it directly. Every file written through the FS is structured
// as a small plaintext header carrying a barrier-wrapped per-file data
// encryption key (DEK), followed by a sequence of independently
// encrypted variable-size blocks.
//
// File format (all multi-byte integers are little-endian):
//
//	Offset  Size  Field
//	0       4     magic         = "QENC" ("qENC" while Create of a
//	                            framed log has not yet synced its header
//	                            and commit slots; only such a file may be
//	                            recovered as an empty log)
//	4       1     version       = 0x02; any other is refused
//	5       1     flags         (bit 0: framed log layout)
//	6       2     header_size   = 64 + len(wrapped_dek)
//	8       4     block_size    = 4096
//	12      4     wrapped_dek_size
//	16      48    algorithms    (algorithm header, then zero)
//	64      N     wrapped_dek   (dek | flags | algorithm header,
//	                            sealed by barrier)
//	64+N    *     payload       (sequence of encrypted blocks)
//
// The algorithm header (pkg/crypto/algparams) names the AEAD the payload is
// sealed under. New files name AES-256-GCM unless the FS selects another AEAD
// (FS.algorithms). An open uses the AEAD the file
// names and tries no other one. The header's length varies with the names in
// it; one longer than the 48 bytes is refused. It is stored in the clear, so
// the wrapped DEK carries a copy, and a header that differs from its copy is
// refused.
//
// Each payload block is at most BlockSize plaintext bytes. Its additional
// data starts with the algorithm header. On disk a block is laid out as:
//
//	[ nonce (12B) | ciphertext (1..BlockSize bytes) | tag (16B) ]
//
// For interior blocks the plaintext is exactly BlockSize bytes. The
// trailing block may be shorter when the logical file size is not a
// multiple of BlockSize. Carrying the nonce inline (rather than
// deriving it from a per-file seed plus block index) lets a Sync
// flush a partial trailing block and a subsequent Write extend that
// same block on disk without reusing a nonce — the rewrite samples a
// fresh random nonce.
//
// When the barrier is sealed, file open and creation operations return
// errors wrapping seal.ErrSealed. Files that are already open at the
// time of sealing continue to operate against their cached unwrapped
// DEK; sealing is not retroactive on open file handles. Pebble's
// sstable cache typically holds open handles for hot files, which
// matches this behavior.
package encfs

const (
	// BlockSize is the per-block plaintext size in bytes. AES-256-GCM
	// adds a 12-byte nonce and 16-byte authentication tag inline,
	// making each on-disk block CiphertextBlockSize bytes long when
	// fully populated. 4096 was chosen to match Pebble's default
	// sstable block size, minimising read amplification.
	BlockSize = 4096

	// inlineNonceSize is the AES-GCM nonce length, written inline
	// before each block's ciphertext.
	inlineNonceSize = 12

	// tagSize is the AES-GCM authentication tag length in bytes.
	tagSize = 16

	// BlockOverhead is the fixed per-block on-disk overhead (inline
	// nonce + auth tag) in bytes.
	BlockOverhead = inlineNonceSize + tagSize

	// CiphertextBlockSize is the on-disk size of one fully-populated
	// encrypted block.
	CiphertextBlockSize = BlockSize + BlockOverhead

	// dekSize is the per-file data encryption key length in bytes.
	// AES-256 requires a 32-byte key.
	dekSize = 32
)

// barrierKEK is the subset of seal.StorageBarrier the encfs package
// depends on. Defined as an interface so unit tests can substitute a
// deterministic in-memory fake; production code passes a concrete
// *seal.StorageBarrier through the public New constructor.
type barrierKEK interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}
