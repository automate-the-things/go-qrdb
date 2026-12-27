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

package unix

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The seal-store verbs are embedded-only (ruling 1234,
// transport.EmbeddedOnlyOperations): the unix socket counts as remote
// (embedded-only means in-process only) and refuses each with
// *transport.EmbeddedOnlyError and no I/O. Seal and unseal stay on this
// transport (transport_barrier.go).
var _ transport.SealStoreClient = (*Transport)(nil)

// SealStorePut is embedded-only; it returns *transport.EmbeddedOnlyError.
func (t *Transport) SealStorePut(context.Context, *transport.SealStorePutRequest) error {
	return transport.RefuseEmbeddedOnly("unix", transport.OpSealStorePut)
}

// SealStoreGet is embedded-only; it returns *transport.EmbeddedOnlyError.
func (t *Transport) SealStoreGet(context.Context, *transport.SealStoreGetRequest) (*transport.SealStoreGetResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("unix", transport.OpSealStoreGet)
}

// SealStoreDelete is embedded-only; it returns *transport.EmbeddedOnlyError.
func (t *Transport) SealStoreDelete(context.Context, *transport.SealStoreDeleteRequest) error {
	return transport.RefuseEmbeddedOnly("unix", transport.OpSealStoreDelete)
}

// SealStoreList is embedded-only; it returns *transport.EmbeddedOnlyError.
func (t *Transport) SealStoreList(context.Context) (*transport.SealStoreListResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("unix", transport.OpSealStoreList)
}

// SealStoreReseal is embedded-only; it returns *transport.EmbeddedOnlyError.
func (t *Transport) SealStoreReseal(context.Context, *transport.SealStoreResealRequest) error {
	return transport.RefuseEmbeddedOnly("unix", transport.OpSealStoreReseal)
}

// SealStoreStatus is embedded-only; it returns *transport.EmbeddedOnlyError.
func (t *Transport) SealStoreStatus(context.Context) (*transport.SealStoreStatusResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("unix", transport.OpSealStoreStatus)
}
