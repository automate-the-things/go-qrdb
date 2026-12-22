// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package tenantxfer drives a chunked tenant transfer for the remote
// transports. ExportTenant and ImportTenant keep taking and returning the
// whole bundle; underneath, a bundle larger than one chunk moves as a
// server-side transfer of ChunkBytes pieces, so no single message comes
// near a transport's message cap.
package tenantxfer

import (
	"context"
	"fmt"
	"time"
)

// ChunkBytes is the size of one transfer chunk. It matches the server's
// service.TenantTransferChunkBytes.
const ChunkBytes = 1 << 20

// MaxBundleBytes bounds the bundle a client reassembles. It matches the
// server's service.TenantTransferMaxBundleBytes.
const MaxBundleBytes = 1 << 30

// AbortTimeout bounds the abort Run sends after a failed append. The abort
// is detached from the caller's cancellation so a cancelled import still
// releases its transfer, but it never outlives this deadline: a server that
// stops answering leaves the transfer to expire there.
var AbortTimeout = 10 * time.Second

// ReadFunc reads the export transfer from offset. It returns the bytes
// read and whether they reach the end of the bundle.
type ReadFunc func(ctx context.Context, offset uint64) ([]byte, bool, error)

// ReadAll reads an export transfer of size bytes from its start to EOF.
func ReadAll(ctx context.Context, size uint64, read ReadFunc) ([]byte, error) {
	if size > MaxBundleBytes {
		return nil, fmt.Errorf("tenant bundle of %d bytes exceeds the %d byte limit", size, MaxBundleBytes)
	}
	bundle := make([]byte, 0, size)
	for {
		data, eof, err := read(ctx, uint64(len(bundle)))
		if err != nil {
			return nil, err
		}
		bundle = append(bundle, data...)
		if uint64(len(bundle)) > size {
			return nil, fmt.Errorf("tenant export transfer sent %d bytes, more than the %d announced", len(bundle), size)
		}
		if eof {
			break
		}
		if len(data) == 0 {
			return nil, fmt.Errorf("tenant export transfer stalled at offset %d of %d", len(bundle), size)
		}
	}
	if uint64(len(bundle)) != size {
		return nil, fmt.Errorf("tenant export transfer ended at %d bytes, want %d", len(bundle), size)
	}
	return bundle, nil
}

// Chunked reports whether bundle is too large to send inline and so moves
// as an import transfer.
func Chunked(bundle []byte) bool { return len(bundle) > ChunkBytes }

// Import is the server side of an import transfer.
type Import[R any] struct {
	// Begin opens the transfer and returns its id.
	Begin func(ctx context.Context) (string, error)
	// Append stages chunk seq of the transfer.
	Append func(ctx context.Context, id string, seq uint64, chunk []byte) error
	// Commit verifies the staged bundle and imports it.
	Commit func(ctx context.Context, id string) (R, error)
	// Abort releases the transfer after a failed append.
	Abort func(ctx context.Context, id string) error
}

// Run moves bundle through an import transfer in ChunkBytes pieces and
// commits it. An append that fails aborts the transfer; the abort's own
// error is dropped in favour of the append's, and the abort waits at most
// AbortTimeout even when ctx is already cancelled. A failed commit has already
// released the transfer on the server.
func (x Import[R]) Run(ctx context.Context, bundle []byte) (R, error) {
	var zero R
	id, err := x.Begin(ctx)
	if err != nil {
		return zero, err
	}
	for seq := uint64(0); len(bundle) > 0; seq++ {
		n := min(len(bundle), ChunkBytes)
		if err := x.Append(ctx, id, seq, bundle[:n]); err != nil {
			actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), AbortTimeout)
			_ = x.Abort(actx, id)
			cancel()
			return zero, err
		}
		bundle = bundle[n:]
	}
	return x.Commit(ctx, id)
}
