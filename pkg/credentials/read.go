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
	"bytes"
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// CredentialRead is one read of a credential: its value with the version
// read, the backend that holds it and the custody class recorded for it.
type CredentialRead struct {
	// Name is the credential's name.
	Name string

	// Version is the version read. A credential written before versions
	// were tracked reads as version 1.
	Version uint64

	// Value holds the credential bytes; the caller destroys it.
	Value *secure.Buffer

	// Backend describes the backend the service reads from.
	Backend BackendDescriptor

	// Custody is the custody class recorded with the version read; a
	// version with none recorded reads as CustodyPlatform.
	Custody CustodyClass
}

// ReadCredential reads version of the named credential (0 is the current
// version) with the custody class recorded for it. It fails as
// RetrieveCredentialVersionBuffer does.
func (s *CredentialService) ReadCredential(ctx context.Context, name string, version uint64) (*CredentialRead, error) {
	if s.strategy == StrategyManual {
		return s.readManual(ctx, name, version)
	}
	if s.strategy != StrategyBarrier {
		return nil, ErrInvalidStrategy
	}
	if err := validateName(name); err != nil {
		return nil, err
	}
	// The metadata, the value and the metadata again are read under one
	// admission, so one store binding, and the read is retried while a
	// write lands between them: the version and custody returned are the
	// ones of the bytes returned, never a rotation's neighbour.
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	for range rotationMetaRetries {
		_, before, err := s.readBarrierMeta(ctx, name)
		if err != nil {
			return nil, err
		}
		var buf *secure.Buffer
		if version == 0 {
			buf, err = s.retrieveBarrier(ctx, name)
		} else {
			buf, err = s.retrieveBarrierVersion(ctx, name, version)
		}
		if err != nil {
			return nil, err
		}
		if h := s.testHooks.afterReadValue; h != nil {
			h()
		}
		meta, after, err := s.readBarrierMeta(ctx, name)
		if err != nil {
			buf.Destroy()
			return nil, err
		}
		if bytes.Equal(before, after) && (before == nil) == (after == nil) {
			return s.credentialRead(name, version, buf, meta), nil
		}
		buf.Destroy()
	}
	return nil, &OperationError{Op: "read credential", Cause: ErrRotationMetaContended}
}

// credentialRead assembles a CredentialRead of buf, read as version (0 is
// the current one) of name, with meta the record it was read under.
func (s *CredentialService) credentialRead(name string, version uint64, buf *secure.Buffer, meta *credentialMeta) *CredentialRead {
	read := &CredentialRead{
		Name:    name,
		Version: version,
		Value:   buf,
		Backend: s.backend.Descriptor(),
		Custody: meta.custodyOf(version),
	}
	if version == 0 {
		read.Version = 1
		if meta != nil && meta.CurrentVersion != 0 {
			read.Version = meta.CurrentVersion
		}
	}
	return read
}

// readManual reads version (0 is the current one) of the manual credential
// name. The value and the record that numbers it are taken under one hold
// of the read lock, so a store landing between them never pairs the value
// read with the version of the value replacing it. A current read of a
// credential not yet submitted blocks for its submission, as
// RetrieveCredentialBuffer does, then reads again under the lock.
func (s *CredentialService) readManual(ctx context.Context, name string, version uint64) (*CredentialRead, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	for range rotationMetaRetries {
		read, ok, err := s.readManualLocked(ctx, name, version)
		if ok {
			return read, err
		}
		buf, err := s.retrieveManual(ctx, name)
		if err != nil {
			return nil, err
		}
		buf.Destroy()
	}
	return nil, &OperationError{Op: "read credential", Cause: ErrRotationMetaContended}
}

// readManualLocked reads version of name and its record under the read
// lock. ok is false only for a current read of a credential with no value.
func (s *CredentialService) readManualLocked(ctx context.Context, name string, version uint64) (read *CredentialRead, ok bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	meta := s.manualMeta[name]
	var buf *secure.Buffer
	if version == 0 {
		sec, exists := s.manualCreds[name]
		if !exists {
			return nil, false, nil
		}
		buf, err = sec.Open(ctx)
	} else {
		buf, err = s.retrieveManualVersionLocked(ctx, name, version)
	}
	if err != nil {
		return nil, true, err
	}
	return s.credentialRead(name, version, buf, meta), true, nil
}

// readMetaFor returns the named credential's metadata record, nil when it
// has none.
func (s *CredentialService) readMetaFor(ctx context.Context, name string) (*credentialMeta, error) {
	if s.strategy == StrategyManual {
		s.mu.RLock()
		defer s.mu.RUnlock()
		if m := s.manualMeta[name]; m != nil {
			c := *m
			return &c, nil
		}
		return nil, nil
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.loadBarrierMeta(ctx, name)
}
