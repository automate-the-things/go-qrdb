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

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// CredentialLifecycleServicer is the transport-neutral surface of the
// credential lifecycle verbs: soft delete, undelete, destroy and per-credential
// metadata. CredentialService implements it. A transport reaches it through
// CredentialLifecycle, so a CredentialServicer that does not serve these verbs
// answers them with credentials.ErrStrategyNotSupported.
type CredentialLifecycleServicer interface {
	// CredentialSoftDelete marks name deleted and keeps every version.
	// Reads then return credentials.ErrCredentialDeleted.
	CredentialSoftDelete(ctx context.Context, name string) error

	// CredentialUndelete makes a soft-deleted credential live again.
	CredentialUndelete(ctx context.Context, name string) error

	// CredentialDestroyVersions wipes the data of the named versions, or of
	// every retained version when none is named, and keeps their numbers.
	CredentialDestroyVersions(ctx context.Context, name string, versions ...uint64) error

	// CredentialSetMetadata replaces name's metadata; an empty map clears it.
	CredentialSetMetadata(ctx context.Context, name string, md map[string]string) error

	// CredentialDescribe returns name's version, delete and destroy state and
	// metadata, never a value.
	CredentialDescribe(ctx context.Context, name string) (*credentials.CredentialInfo, error)
}

var _ CredentialLifecycleServicer = (*CredentialService)(nil)

// CredentialLifecycle returns svc's lifecycle verbs, or
// credentials.ErrStrategyNotSupported when svc does not serve them.
func CredentialLifecycle(svc CredentialServicer) (CredentialLifecycleServicer, error) {
	lc, ok := svc.(CredentialLifecycleServicer)
	if !ok {
		return nil, credentials.ErrStrategyNotSupported
	}
	return lc, nil
}

// CredentialSoftDelete implements CredentialLifecycleServicer.
func (s *CredentialService) CredentialSoftDelete(ctx context.Context, name string) error {
	c, err := s.storeFor(ctx, name)
	if err != nil {
		return err
	}
	return c.SoftDeleteCredential(ctx, name)
}

// CredentialUndelete implements CredentialLifecycleServicer.
func (s *CredentialService) CredentialUndelete(ctx context.Context, name string) error {
	c, err := s.storeFor(ctx, name)
	if err != nil {
		return err
	}
	return c.UndeleteCredential(ctx, name)
}

// CredentialDestroyVersions implements CredentialLifecycleServicer.
func (s *CredentialService) CredentialDestroyVersions(ctx context.Context, name string, versions ...uint64) error {
	c, err := s.storeFor(ctx, name)
	if err != nil {
		return err
	}
	return c.DestroyCredentialVersions(ctx, name, versions...)
}

// CredentialSetMetadata implements CredentialLifecycleServicer.
func (s *CredentialService) CredentialSetMetadata(ctx context.Context, name string, md map[string]string) error {
	c, err := s.storeFor(ctx, name)
	if err != nil {
		return err
	}
	return c.SetCredentialMetadata(ctx, name, md)
}

// CredentialDescribe implements CredentialLifecycleServicer.
func (s *CredentialService) CredentialDescribe(ctx context.Context, name string) (*credentials.CredentialInfo, error) {
	c, err := s.storeFor(ctx, name)
	if err != nil {
		return nil, err
	}
	return c.DescribeCredential(ctx, name)
}
