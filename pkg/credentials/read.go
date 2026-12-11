// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package credentials

import (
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
	buf, err := s.RetrieveCredentialVersionBuffer(ctx, name, version)
	if err != nil {
		return nil, err
	}
	meta, err := s.readMetaFor(ctx, name)
	if err != nil {
		buf.Destroy()
		return nil, err
	}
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
	return read, nil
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
