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

package objstore

import (
	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objfactory "github.com/jeremyhahn/go-objstore/pkg/factory"
)

// archiveProviders are the go-objstore providers that are archive tiers:
// backup and archive destinations only, whose reads are delayed or billed per
// restore. They cannot hold the SSTables of an LSM store
// (object-storage-lsm), so OpenStore refuses them.
var archiveProviders = map[string]struct{}{
	"glacier":      {},
	"azurearchive": {},
}

// Store is the go-objstore store OpenStore returns. Callers outside the
// storage seam name it through this alias, so only this package imports
// go-objstore.
type Store = objcommon.Storage

// OpenStore resolves provider to a go-objstore store exactly as New does (an
// inline credential setting refused, the provider resolved from the registry,
// credential files read only when the provider declares it reads them) but
// without the flat engine's commit journal or its format marker. The store is
// for the LSM layout (object-storage-lsm): call EnsureLSMFormat on it before
// the first NewRemote.
//
// Before any credential file is read it makes the refusals CheckProvider
// reports, in the same order: an empty provider is storage.ErrInvalidPath; an
// archive-tier provider (glacier, azurearchive) is a
// *ArchiveTierUnsupportedError, refused before any setting is checked or
// credential file read, by New as well. The credential handles are
// released before OpenStore returns; the caller owns the store.
func OpenStore(provider string, settings map[string]string, opts ...Option) (Store, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	store, create, creds, release, err := openStore(provider, settings, o)
	defer release()
	if err != nil {
		return nil, err
	}
	// As New does, but with no journal: a store on a symlinked root is
	// reopened on its physical root, else its walk lists nothing. The
	// store a reopen replaces is released at once, and the opened store is
	// released if the reopen fails: the caller only ever holds the store
	// returned.
	canonical, physical, err := canonicalStore(provider, create, settings, store, creds)
	if err != nil {
		_ = closeStores(store)
		return nil, err
	}
	if _, walked := walkedRoots[provider]; walked && physical != settings[walkedRoots[provider]] {
		if err := closeStores(store); err != nil {
			_ = closeStores(canonical)
			return nil, err
		}
	}
	return canonical, nil
}

// openStore is the store resolution New and OpenStore share: it refuses an
// inline credential setting, resolves the provider once (an unknown one
// refused before any credential file is read), opens the credential files the
// provider declares it reads, and calls the provider's creator. It returns
// the creator and credentials so New can open its journal store with them,
// and release, which the caller must call once the credentials are no longer
// needed; release is never nil.
func openStore(provider string, settings map[string]string, o options) (store objcommon.Storage, creator objfactory.StorageCreator, creds objcommon.Credentials, release func(), err error) {
	release = func() {}
	resolved, err := preflight(provider, settings, o)
	if err != nil {
		return nil, nil, objcommon.Credentials{}, release, err
	}
	creds, release, err = openCredentials(o.credentials)
	if err != nil {
		return nil, nil, objcommon.Credentials{}, release, err
	}
	creator = resolved.creator
	if o.ownerOnly {
		creator = ownerOnlyCreator(provider, creator)
	}
	store, err = creator(settings, creds)
	if err != nil {
		return nil, nil, objcommon.Credentials{}, release, credentialOpenError(o.credentials, err)
	}
	return store, creator, creds, release, nil
}
