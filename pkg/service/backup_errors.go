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

package service

import "strconv"

// ---------------------------------------------------------------------------
// Backup errors
// ---------------------------------------------------------------------------

// BackupNotFoundError is returned when a backup ID does not exist.
type BackupNotFoundError struct {
	ID string
}

// Error returns a human-readable description.
func (e *BackupNotFoundError) Error() string {
	return "service: backup not found: " + e.ID
}

// BackupEmptyDestinationError is returned when a backup request has
// an empty destination.
type BackupEmptyDestinationError struct{}

// Error returns a human-readable description.
func (e *BackupEmptyDestinationError) Error() string {
	return "service: backup destination must not be empty"
}

// BackupEmptyIDError is returned when a backup operation is called
// with an empty backup ID.
type BackupEmptyIDError struct{}

// Error returns a human-readable description.
func (e *BackupEmptyIDError) Error() string {
	return "service: backup ID must not be empty"
}

// BackupEncryptionKeyRequiredError is returned when encryption is
// EXPLICITLY requested (BackupOptions.Encryption names a non-none
// algorithm) but no key is provided.
type BackupEncryptionKeyRequiredError struct{}

// Error returns a human-readable description.
func (e *BackupEncryptionKeyRequiredError) Error() string {
	return "service: encryption key is required when encryption is enabled"
}

// BackupEncryptionRequiredError is returned when a backup request supplies
// neither an explicit encryption choice (BackupOptions.Encryption is empty)
// nor a key reference. The default is EncryptionAES256, so defaulting into
// it without key material would either mint a key this package does not
// have, or silently fall back to plaintext -- both wrong. The caller must
// choose: supply BackupOptions.KeyRef (the bare NAME of a key file inside
// the server's configured key directory for the built-in "software"
// keywrap provider, never a path, or a hardware/cloud-KMS reference a
// go-xkms-registered provider resolves) to keep the default, or set
// BackupOptions.Encryption to EncryptionNone outright to get plaintext.
//
// On a standalone node (Mode is BackupRunModeStandalone) there is no
// plaintext choice, and asking for one is refused with this error too.
type BackupEncryptionRequiredError struct {
	Mode BackupRunMode
}

// Error returns a human-readable description.
func (e *BackupEncryptionRequiredError) Error() string {
	if e.Mode == BackupRunModeStandalone {
		return "service: a standalone node's backups are always encrypted (aes256); supply a key reference"
	}
	return "service: backups are encrypted by default (aes256); supply a key reference, or explicitly request encryption \"none\""
}

// BackupStrictTenantPlaintextError is returned when a standalone backup or
// restore request would take a strict-isolation tenant's unit to
// plaintext: a backup with encryption "none" (or no key reference), or a
// restore with the plaintext opt-in (AllowPlaintext / allow_plaintext),
// whose scope holds the tenant. A strict tenant's unit stays under the
// tenant's own key (owner decision DS-11434).
type BackupStrictTenantPlaintextError struct {
	TenantID string
}

// Error returns a human-readable description.
func (e *BackupStrictTenantPlaintextError) Error() string {
	return "service: tenant " + e.TenantID + " is strict-isolation; its backup unit stays encrypted under the tenant's key and is never plaintext"
}

// BackupTenantKeyUnavailableError is returned when a strict-isolation
// tenant's unit, held under the tenant's own key, cannot be captured or
// opened on this node: the tenant's barrier is sealed or absent, or its
// key is not the one that wrapped the unit. The operator key is never
// tried in its place; the tenant unseals its barrier and the request is
// run again.
type BackupTenantKeyUnavailableError struct {
	TenantID string
	Err      error
}

// Error returns a human-readable description.
func (e *BackupTenantKeyUnavailableError) Error() string {
	msg := "service: tenant " + e.TenantID + "'s backup unit is held under the tenant's key, which this node cannot use"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying cause.
func (e *BackupTenantKeyUnavailableError) Unwrap() error { return e.Err }

// BackupDecryptionFailedError is returned when a backup's envelope cannot
// be processed: resolving its keywrap.Provider failed (an unregistered
// KeyProviderID, at either create or restore time), or wrapping or
// unwrapping its DEK failed (a bad key reference, the wrong KEK, or a
// tampered wrapped DEK). These collapse to this one typed, fail-closed
// error -- deliberately not distinguished from each other -- so a caller
// cannot use the difference to narrow down a correct key. A shard's OWN
// AES-256-GCM authentication failure (tampered ciphertext) is a
// DIFFERENT error, *BackupVerificationFailedError wrapping
// *BackupShardIntegrityError -- it is checked at a different layer (the
// shard's own AEAD tag, never the KEK or the wrapped DEK) and is never
// collapsed into this one.
type BackupDecryptionFailedError struct {
	BackupID string
	Err      error
}

// Error returns a human-readable description.
func (e *BackupDecryptionFailedError) Error() string {
	msg := "service: backup decryption failed"
	if e.BackupID != "" {
		msg += " for " + e.BackupID
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error.
func (e *BackupDecryptionFailedError) Unwrap() error {
	return e.Err
}

// BackupCreateError is returned when backup creation fails.
type BackupCreateError struct {
	Err error
}

// BackupDedicatedStoreError refuses a standalone backup or restore whose
// selection covers a database served from its own dedicated local store (a
// database with its own barrier and data directory): no unit carries that
// store, so a capture would report success without the database's data. It
// is wrapped in a BackupCreateError.
type BackupDedicatedStoreError struct {
	Unit     string
	Database string
}

// Error returns a human-readable description naming the database.
func (e *BackupDedicatedStoreError) Error() string {
	return "unit " + e.Unit + ": database " + strconv.Quote(e.Database) +
		" is served from a dedicated local store, which standalone backups do not carry"
}

// Error returns a human-readable description.
func (e *BackupCreateError) Error() string {
	return "service: backup creation failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *BackupCreateError) Unwrap() error {
	return e.Err
}

// BackupRunModeMismatchError is returned when a node is asked to restore or
// read a backup taken in the other run mode. There is no conversion between
// a raft backup and a standalone one.
type BackupRunModeMismatchError struct {
	BackupID   string
	BackupMode BackupRunMode
	NodeMode   BackupRunMode
}

// Error returns a human-readable description.
func (e *BackupRunModeMismatchError) Error() string {
	return "service: backup " + e.BackupID + " was taken in mode " + string(e.BackupMode) +
		" and cannot be restored on a node in mode " + string(e.NodeMode)
}

// BackupAddressingModeError is returned when a request selects what to back
// up or restore in the terms of the other run mode: shard IDs on a
// standalone node, or tenants and databases on a raft node.
type BackupAddressingModeError struct {
	Field string
	Mode  BackupRunMode
}

// Error returns a human-readable description.
func (e *BackupAddressingModeError) Error() string {
	return "service: " + e.Field + " is not accepted in mode " + string(e.Mode)
}

// BackupRestoreError is returned when backup restoration fails.
type BackupRestoreError struct {
	BackupID string
	Err      error
}

// Error returns a human-readable description.
func (e *BackupRestoreError) Error() string {
	return "service: backup restore failed for " + e.BackupID + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *BackupRestoreError) Unwrap() error {
	return e.Err
}

// BackupChecksumMismatchError is returned when a backup's checksum
// does not match the computed checksum.
type BackupChecksumMismatchError struct {
	Expected string
	Actual   string
}

// Error returns a human-readable description.
func (e *BackupChecksumMismatchError) Error() string {
	return "service: backup checksum mismatch: expected " + e.Expected + ", got " + e.Actual
}

// BackupInvalidCompressionError is returned when an unrecognized
// compression type is specified.
type BackupInvalidCompressionError struct {
	Compression string
}

// Error returns a human-readable description.
func (e *BackupInvalidCompressionError) Error() string {
	return "service: invalid backup compression type: " + e.Compression
}

// BackupInvalidEncryptionError is returned when an unrecognized
// encryption type is specified.
type BackupInvalidEncryptionError struct {
	Encryption string
}

// Error returns a human-readable description.
func (e *BackupInvalidEncryptionError) Error() string {
	return "service: invalid backup encryption type: " + e.Encryption
}

// BackupShardIntegrityError is returned when a shard's own AES-256-GCM
// authentication fails during restore -- its stored ciphertext was
// tampered with, or does not belong to this backup (a different shard ID,
// a different backup entirely). It is distinct from
// keywrap.UnwrapFailedError (which names a wrong KEK or a tampered wrapped
// DEK, one layer up): conflating the two previously surfaced a shard
// ciphertext tamper as "wrong key-encrypting key", which is misleading --
// the KEK and the wrapped DEK were never involved in checking a single
// shard's own authentication tag.
type BackupShardIntegrityError struct{}

// Error returns a human-readable description.
func (e *BackupShardIntegrityError) Error() string {
	return "service: shard ciphertext failed authentication (tampered, or belongs to a different shard/backup)"
}

// BackupShardNotFoundError is returned when a specific shard ID has no
// stored payload in a backup's artifact -- distinct from
// *BackupDecryptionFailedError, which names a cryptographic failure. A
// caller asking for a shard this backup never captured gets told exactly
// that, not a decryption failure that never happened.
type BackupShardNotFoundError struct {
	BackupID string
	ShardID  uint64
}

// Error returns a human-readable description.
func (e *BackupShardNotFoundError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) + " not found in backup " + e.BackupID
}

// BackupManifestInvalidError is returned when a backup's authenticated
// manifest -- the sealed header binding its format version, algorithm,
// key-wrap provider, key reference, and its exact sorted shard set with a
// per-shard digest -- fails to authenticate or decode. Because the
// manifest is sealed under the backup's own DEK, this collapses the same
// two causes *BackupDecryptionFailedError's own Unwrap does (the wrong
// KEK, or tampering) and deliberately does not distinguish them.
type BackupManifestInvalidError struct {
	BackupID string
}

// Error returns a human-readable description.
func (e *BackupManifestInvalidError) Error() string {
	return "service: backup " + e.BackupID + "'s manifest failed to authenticate"
}

// BackupMetadataMismatchError is returned when a backup's stored metadata
// (BackupInfo.Encryption) and its artifact disagree about whether the
// backup is encrypted -- an envelope is present while the metadata claims
// "none", metadata claims encryption but no envelope was stored, or the
// authenticated manifest's own backup ID, destination, or provider does
// not match the metadata it was read alongside. Each of these is a sign
// the backup's metadata was tampered with independently of its
// cryptographic artifact (go-qrdb security review, backup-encrypt-default
// #B2): restore refuses rather than trusting whichever side the caller's
// code path happens to read first.
type BackupMetadataMismatchError struct {
	BackupID string
}

// Error returns a human-readable description.
func (e *BackupMetadataMismatchError) Error() string {
	return "service: backup " + e.BackupID + "'s stored metadata and its artifact disagree about encryption"
}

// BackupVerificationFailedError is RestoreBackup's (and
// DecryptBackupShard's) single top-level, fail-closed verification error:
// at least one target shard failed authentication, digest verification
// against the backup's manifest, or was simply absent from the artifact,
// BEFORE any shard was imported. RestoreBackup verifies and decrypts
// EVERY target shard before importing ANY of them (go-qrdb security
// review, backup-encrypt-default #B1) specifically so a tampered or
// missing shard never leaves an earlier shard already imported with no
// top-level error to show for it.
type BackupVerificationFailedError struct {
	BackupID string
	ShardID  uint64
	Err      error
}

// Error returns a human-readable description.
func (e *BackupVerificationFailedError) Error() string {
	return "service: backup " + e.BackupID + " failed verification at shard " +
		strconv.FormatUint(e.ShardID, 10) + ", before importing any shard: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *BackupVerificationFailedError) Unwrap() error {
	return e.Err
}

// BackupEnvelopeVersionError is returned when a backup's envelope names a
// FormatVersion this build does not implement. FormatVersion is recorded
// in the envelope itself (never inferred) precisely so a future format
// change can be detected rather than misapplied: this build's manifest/
// shard AAD shape is tied to envelopeFormatVersion, and silently reusing
// it against bytes a different, unrecognized format produced would be a
// decode, not a refusal.
type BackupEnvelopeVersionError struct {
	BackupID      string
	FormatVersion uint32
}

// Error returns a human-readable description.
func (e *BackupEnvelopeVersionError) Error() string {
	return "service: backup " + e.BackupID + "'s envelope format version " +
		strconv.FormatUint(uint64(e.FormatVersion), 10) + " is not supported by this build"
}

// BackupManifestAlgorithmError is returned when a backup's authenticated
// manifest names an Algorithm this build does not implement. The manifest
// is sealed under the backup's own DEK, so a value other than this
// build's one supported algorithm cannot be explained as tampering this
// build could still safely decrypt under -- it names a format this build
// does not know how to read.
type BackupManifestAlgorithmError struct {
	BackupID  string
	Algorithm string
}

// Error returns a human-readable description.
func (e *BackupManifestAlgorithmError) Error() string {
	return "service: backup " + e.BackupID + "'s manifest names unsupported algorithm " + e.Algorithm
}

// BackupKeyDirNotConfiguredError is returned when the built-in "software"
// key-wrap provider is resolved but no key directory was ever configured
// for it (BackupServiceOption WithKeyDir, or lifecycle.Infra.KeyDir).
// Every key file the software provider reads must live inside one
// configured directory (go-qrdb security review, backup-encrypt-default
// #B4); there is no default directory to fall back to.
type BackupKeyDirNotConfiguredError struct{}

// Error returns a human-readable description.
func (e *BackupKeyDirNotConfiguredError) Error() string {
	return "service: no key directory configured for the \"software\" key-wrap provider " +
		"(set BackupServiceOption WithKeyDir, or lifecycle.Infra.KeyDir)"
}

// BackupPlaintextRestoreNotAllowedError is returned by RestoreBackup and
// DecryptBackupShard when a backup's STORED state is plaintext
// (BackupInfo.Encryption == EncryptionNone) and the caller did not set
// RestoreOptions.AllowPlaintext (or, on the offline disaster-recovery
// path, pass the equivalent allowPlaintext argument). It is never
// inferred from the backup's own metadata: an attacker who flips
// BackupInfo.Encryption to "none" AND deletes the backup's envelope
// object produces a backup whose stored state is internally consistent
// plaintext, indistinguishable from a genuine one by
// checkEncryptionConsistency alone, so this refusal requires the
// caller's explicit, per-call opt-in rather than trusting that
// consistency (go-qrdb security review, backup-encrypt-default round 4).
type BackupPlaintextRestoreNotAllowedError struct {
	BackupID string
}

// Error returns a human-readable description.
func (e *BackupPlaintextRestoreNotAllowedError) Error() string {
	return "service: backup " + e.BackupID + " is stored as plaintext; restoring it requires an explicit opt-in (AllowPlaintext)"
}

// RestoreTargetNotEmptyError is returned when a standalone restore target
// unit already holds a record: a restore targets a fresh node only.
type RestoreTargetNotEmptyError struct {
	Unit string
}

func (e *RestoreTargetNotEmptyError) Error() string {
	return "service: restore target " + e.Unit + " is not empty"
}

// BackupFullRestoreOnlineError is returned when a restore request reaching
// a running standalone node selects no tenant or database. A full restore
// (the audit trail, the system unit and every tenant) runs only at boot,
// onto an empty data directory, before the trail opens and any listener
// accepts a request; online, a restore names what it restores.
type BackupFullRestoreOnlineError struct {
	BackupID string
}

func (e *BackupFullRestoreOnlineError) Error() string {
	return "service: backup " + e.BackupID + ": a full standalone restore runs only at boot; select tenants or databases to restore online"
}

// BackupNotWholeNodeError is returned when a full standalone restore names
// a backup that captured selected tenants or databases only. A full
// restore recovers the whole node, so it takes a whole-node backup; a
// selected backup restores through a request that selects from it.
type BackupNotWholeNodeError struct {
	BackupID string
}

func (e *BackupNotWholeNodeError) Error() string {
	return "service: backup " + e.BackupID + " captured selected units only; a full restore needs a whole-node backup"
}

// BackupUnitNotFoundError is returned when a standalone request names a unit
// (a tenant, or a database of a unit) the node or the backup does not hold.
type BackupUnitNotFoundError struct {
	Unit string
}

func (e *BackupUnitNotFoundError) Error() string {
	return "service: backup unit " + e.Unit + " not found"
}
