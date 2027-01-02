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

package credentials

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// Soft delete, destroy and per-credential metadata (barrier strategy).
//
// All three live in the credential's metadata record, written in one
// guarded batch with any value deletes, so a concurrent store, rotation or
// hard delete either lands before the record is read or makes the write
// retry against what it left:
//
//   - SoftDeleteCredential sets DeletedAt and keeps every version. Reads and
//     rotations refuse the credential with ErrCredentialDeleted until
//     UndeleteCredential clears the mark or a StoreCredential replaces the
//     value. DeleteCredential stays the hard purge.
//   - DestroyCredentialVersions wipes the data of the named versions (all
//     when none is named) and records their numbers in Destroyed: reading
//     one returns ErrVersionDestroyed, and no later version reuses one.
//   - SetCredentialMetadata replaces the credential's metadata map, which
//     DescribeCredential returns together with the delete and destroy state.
//     Metadata is not secret: it is kept in the clear in the record.

// Metadata limits.
const (
	// MaxMetadataEntries is the most entries one credential's metadata holds.
	MaxMetadataEntries = 64
	// MaxMetadataKeyLen is the longest metadata key, in bytes.
	MaxMetadataKeyLen = 128
	// MaxMetadataValueLen is the longest metadata value, in bytes.
	MaxMetadataValueLen = 1024
)

// CredentialInfo describes a credential without its value.
type CredentialInfo struct {
	// Name is the credential's name.
	Name string
	// CurrentVersion is the version a plain read returns.
	CurrentVersion uint64
	// DeletedAt is when the credential was soft-deleted, zero when live.
	DeletedAt time.Time
	// Destroyed lists the versions whose data was destroyed, ascending.
	Destroyed []uint64
	// Metadata is the credential's metadata, nil when it has none.
	Metadata map[string]string
}

// currentVersion is the version a plain read returns: an untracked legacy
// value is version 1.
func (m *credentialMeta) currentVersion() uint64 {
	if m.CurrentVersion == 0 {
		return 1
	}
	return m.CurrentVersion
}

// destroyed reports whether version's data was destroyed.
func (m *credentialMeta) destroyed(version uint64) bool {
	return slices.Contains(m.Destroyed, version)
}

// refuseRead returns the error a read of version (0: the current one) gets
// from this record, nil when the read may proceed.
func (m *credentialMeta) refuseRead(version uint64) error {
	if !m.DeletedAt.IsZero() {
		return ErrCredentialDeleted
	}
	if version == 0 {
		version = m.currentVersion()
	}
	if m.destroyed(version) {
		return ErrVersionDestroyed
	}
	return nil
}

// reviveForStore applies a StoreCredential to the record: the credential is
// live again. The store numbers its value itself (storeBarrierWith): a value
// stored over a destroyed current version takes the next number once, so the
// destroyed one stays destroyed.
func (m *credentialMeta) reviveForStore() {
	m.DeletedAt = time.Time{}
}

// refuseCurrentRead returns the error a plain read of name gets, nil when
// it may proceed. A missing record is a legacy credential and is served. A
// record that is present but cannot be decoded fails the read closed: it
// may mark the credential deleted or its current version destroyed, whose
// value soft deletion keeps in storage.
func (s *CredentialService) refuseCurrentRead(ctx context.Context, name string) error {
	raw, err := s.getOptional(ctx, metaKey(name))
	if err != nil {
		return readFailure("retrieve", err, ErrCredentialNotFound)
	}
	if raw == nil {
		return nil
	}
	var meta credentialMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		s.logger.Warn("credential metadata record undecodable; refusing the read",
			slog.String("name", name), slog.String("error", err.Error()))
		return &OperationError{Op: "decode meta", Cause: err}
	}
	return meta.refuseRead(0)
}

// barrierOnly runs the preamble of a barrier-only operation: migration,
// name validation and the strategy check.
func (s *CredentialService) barrierOnly(ctx context.Context, name string) (func(), error) {
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateName(name); err != nil {
		release()
		return nil, err
	}
	if s.strategy != StrategyBarrier {
		release()
		return nil, ErrStrategyNotSupported
	}
	return release, nil
}

// lifecycleOnly runs the preamble of a lifecycle mutation (op names it in
// a *LifecycleInactiveError): the strategy check, the activation gate, name
// validation and validate, when given, and only then the migration, so a
// call any check refuses writes nothing and returns that check's error, in
// the order the credentials row of docs/SPEC.md states: a non-barrier store
// answers ErrStrategyNotSupported, an inactive gate ErrLifecycleInactive.
func (s *CredentialService) lifecycleOnly(ctx context.Context, name, op string, validate func() error) (func(), error) {
	if s.strategy != StrategyBarrier {
		return nil, ErrStrategyNotSupported
	}
	if !s.sealedFormatActive() {
		return nil, &LifecycleInactiveError{Op: op}
	}
	if err := validateName(name); err != nil {
		return nil, err
	}
	if validate != nil {
		if err := validate(); err != nil {
			return nil, err
		}
	}
	// The checks above write nothing; barrierOnly then admits and migrates
	// exactly as DescribeCredential does, so both paths share its guards.
	return s.barrierOnly(ctx, name)
}

// mutateMeta applies fn to name's metadata record and writes it, with the
// writes fn returns, in one batch guarded on the record and the current
// value it read. fn sees whether a current value is stored. A credential
// with neither a record nor a value is ErrCredentialNotFound.
//
// Every lifecycle mutation goes through it, and it refuses with
// *LifecycleInactiveError, writing nothing, until the cluster gate says
// every member reads lifecycle metadata: the first check of the sealed value
// format (SetSealedFormatGate), which the same release brought, so a member
// that reads one reads the other. The checks of the form with an algorithm
// header are not asked: a lifecycle mutation stores no sealed value.
func (s *CredentialService) mutateMeta(ctx context.Context, name, op string, fn func(meta *credentialMeta, hasValue bool) ([]kvstore.KV, error)) error {
	if !s.sealedFormatActive() {
		return &LifecycleInactiveError{Op: op}
	}
	for range rotationMetaRetries {
		meta, rawMeta, err := s.readBarrierMeta(ctx, name)
		if err != nil {
			return err
		}
		value, err := s.getOptional(ctx, credentialPrefix+name)
		if err != nil {
			return &OperationError{Op: "read credential", Cause: err}
		}
		applied, err := s.tryMutateMeta(ctx, name, meta, rawMeta, value, fn)
		secure.Wipe(value)
		if err != nil {
			return &OperationError{Op: op, Cause: err}
		}
		if applied {
			return nil
		}
	}
	return &OperationError{Op: op, Cause: ErrRotationMetaContended}
}

func (s *CredentialService) tryMutateMeta(ctx context.Context, name string, meta *credentialMeta, rawMeta, value []byte,
	fn func(meta *credentialMeta, hasValue bool) ([]kvstore.KV, error)) (bool, error) {
	// A record alone is no credential: GCExpiredVersions leaves an empty
	// one on a name that never held a value. Only a record whose current
	// version was destroyed stands for a credential with no current value.
	if value == nil && !meta.currentDestroyed(rawMeta) {
		return false, ErrCredentialNotFound
	}
	writes, err := fn(meta, value != nil)
	if err != nil {
		return false, err
	}
	next, err := json.Marshal(meta)
	if err != nil {
		return false, fmt.Errorf("encode meta: %w", err)
	}
	writes = append(writes, kvstore.KV{Key: metaKey(name), Value: next})
	return s.store.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: metaKey(name), Value: rawMeta}, {Key: credentialPrefix + name, Value: value}},
		writes)
}

// SoftDeleteCredential marks name deleted and keeps its versions: reads and
// rotations return ErrCredentialDeleted until UndeleteCredential or a
// StoreCredential. Deleting a deleted credential keeps its first deletion
// time. DeleteCredential is the hard purge.
func (s *CredentialService) SoftDeleteCredential(ctx context.Context, name string) error {
	release, err := s.lifecycleOnly(ctx, name, "soft delete credential", nil)
	if err != nil {
		return err
	}
	defer release()
	var deletedAt time.Time
	err = s.mutateMeta(ctx, name, "soft delete credential", func(meta *credentialMeta, _ bool) ([]kvstore.KV, error) {
		if meta.DeletedAt.IsZero() {
			meta.DeletedAt = s.now().UTC()
		}
		deletedAt = meta.DeletedAt
		return nil, nil
	})
	if err != nil {
		return err
	}
	s.emitAudit(ctx, "soft_delete", name, map[string]any{"deleted_at": deletedAt})
	return nil
}

// UndeleteCredential clears name's soft-delete mark. A live credential is
// left as it is.
func (s *CredentialService) UndeleteCredential(ctx context.Context, name string) error {
	release, err := s.lifecycleOnly(ctx, name, "undelete credential", nil)
	if err != nil {
		return err
	}
	defer release()
	if err := s.mutateMeta(ctx, name, "undelete credential", func(meta *credentialMeta, _ bool) ([]kvstore.KV, error) {
		meta.DeletedAt = time.Time{}
		return nil, nil
	}); err != nil {
		return err
	}
	s.emitAudit(ctx, "undelete", name, nil)
	return nil
}

// DestroyCredentialVersions wipes the data of name's versions, every
// retained one when versions is empty, and keeps their numbers as
// tombstones: reading one returns ErrVersionDestroyed. A version neither
// current nor retained is ErrVersionNotFound; an already destroyed one is
// skipped. It works on a soft-deleted credential too.
func (s *CredentialService) DestroyCredentialVersions(ctx context.Context, name string, versions ...uint64) error {
	release, err := s.lifecycleOnly(ctx, name, "destroy credential versions", nil)
	if err != nil {
		return err
	}
	defer release()
	var destroyed []uint64
	err = s.mutateMeta(ctx, name, "destroy credential versions", func(meta *credentialMeta, hasValue bool) ([]kvstore.KV, error) {
		targets, err := destroyTargets(meta, hasValue, versions)
		if err != nil {
			return nil, err
		}
		current := meta.currentVersion()
		// An untracked legacy value is numbered here, so the next
		// rotation does not reuse the number of the destroyed one.
		meta.CurrentVersion = current
		destroyed = targets
		var writes []kvstore.KV
		for _, v := range targets {
			key := versionKey(name, v)
			if v == current {
				key = credentialPrefix + name
			}
			writes = append(writes, kvstore.KV{Key: key, Delete: true})
			meta.Destroyed = append(meta.Destroyed, v)
		}
		slices.Sort(meta.Destroyed)
		// A destroyed version leaves the history in the same batch: its
		// number stays in Destroyed, and the retention count
		// (RetainVersions) never spends a slot on it.
		meta.History = slices.DeleteFunc(meta.History, func(h credentialMetaEntry) bool {
			return slices.Contains(targets, h.Version)
		})
		return writes, nil
	})
	if err != nil {
		return err
	}
	s.emitAudit(ctx, "destroy_versions", name, map[string]any{"versions": destroyed})
	return nil
}

// destroyTargets resolves the versions a destroy names against the record:
// every live one when none is named.
func destroyTargets(meta *credentialMeta, hasValue bool, versions []uint64) ([]uint64, error) {
	current := meta.currentVersion()
	live := func(v uint64) bool {
		if meta.destroyed(v) {
			return false
		}
		if v == current {
			return hasValue
		}
		return slices.ContainsFunc(meta.History, func(h credentialMetaEntry) bool { return h.Version == v })
	}
	var targets []uint64
	if len(versions) == 0 {
		if live(current) {
			targets = append(targets, current)
		}
		for _, h := range meta.History {
			if h.Version != current && live(h.Version) && !slices.Contains(targets, h.Version) {
				targets = append(targets, h.Version)
			}
		}
		return targets, nil
	}
	for _, v := range versions {
		switch {
		case meta.destroyed(v), slices.Contains(targets, v):
		case live(v):
			targets = append(targets, v)
		default:
			return nil, ErrVersionNotFound
		}
	}
	return targets, nil
}

// SetCredentialMetadata replaces name's metadata with md; an empty md
// clears it. The map is copied. Metadata is stored in the clear.
func (s *CredentialService) SetCredentialMetadata(ctx context.Context, name string, md map[string]string) error {
	release, err := s.lifecycleOnly(ctx, name, "set credential metadata", func() error { return validateMetadata(md) })
	if err != nil {
		return err
	}
	defer release()
	if err := s.mutateMeta(ctx, name, "set credential metadata", func(meta *credentialMeta, _ bool) ([]kvstore.KV, error) {
		meta.Metadata = nil
		if len(md) > 0 {
			meta.Metadata = maps.Clone(md)
		}
		return nil, nil
	}); err != nil {
		return err
	}
	s.emitAudit(ctx, "set_metadata", name, map[string]any{"keys": slices.Sorted(maps.Keys(md))})
	return nil
}

func validateMetadata(md map[string]string) error {
	if len(md) > MaxMetadataEntries {
		return fmt.Errorf("%w: %d entries, at most %d", ErrInvalidMetadata, len(md), MaxMetadataEntries)
	}
	for k, v := range md {
		switch {
		case k == "":
			return fmt.Errorf("%w: empty key", ErrInvalidMetadata)
		case len(k) > MaxMetadataKeyLen:
			return fmt.Errorf("%w: key longer than %d bytes", ErrInvalidMetadata, MaxMetadataKeyLen)
		case len(v) > MaxMetadataValueLen:
			return fmt.Errorf("%w: value of %q longer than %d bytes", ErrInvalidMetadata, k, MaxMetadataValueLen)
		}
	}
	return nil
}

// DescribeCredential returns name's version, delete and destroy state and
// metadata, without its value. It describes a soft-deleted credential too.
func (s *CredentialService) DescribeCredential(ctx context.Context, name string) (*CredentialInfo, error) {
	release, err := s.barrierOnly(ctx, name)
	if err != nil {
		return nil, err
	}
	defer release()
	meta, rawMeta, err := s.readBarrierMeta(ctx, name)
	if err != nil {
		return nil, err
	}
	value, err := s.getOptional(ctx, credentialPrefix+name)
	if err != nil {
		return nil, &OperationError{Op: "read credential", Cause: err}
	}
	secure.Wipe(value)
	if value == nil && !meta.currentDestroyed(rawMeta) {
		return nil, ErrCredentialNotFound
	}
	return &CredentialInfo{
		Name:           name,
		CurrentVersion: meta.currentVersion(),
		DeletedAt:      meta.DeletedAt,
		Destroyed:      slices.Clone(meta.Destroyed),
		Metadata:       maps.Clone(meta.Metadata),
	}, nil
}
