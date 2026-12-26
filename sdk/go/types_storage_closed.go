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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/storage"

// The closed-store error is a client-facing error: every transport can return
// it, so it stays in the light root while the storage engines themselves are
// re-exported from sdk/go/storage.

// StorageClosedError is returned when storage is closed. It carries no data;
// match ErrStorageClosed rather than this type, so that a backend returning
// the sentinel directly is recognized too.
type StorageClosedError = storage.ClosedError

// ErrStorageClosed is the sentinel every closed-store failure unwraps to,
// whichever backend produced it and however deeply it is wrapped:
//
//	if errors.Is(err, sdk.ErrStorageClosed) {
//		// the node closed the store under this call; conclude, do not crash
//	}
//
// It survives the embedded transport intact — the service layer's ProposeError
// and the transport's RequestError both unwrap. The network transports carry
// the CLASSIFICATION (gRPC Unavailable, HTTP 503) but not the value, because a
// status code is all that crosses the wire; a remote caller uses that instead.
var ErrStorageClosed = storage.ErrStorageClosed

// IsStorageClosed reports whether err is, or wraps, the store having been
// closed. Prefer it to comparing error strings.
var IsStorageClosed = storage.IsClosed
