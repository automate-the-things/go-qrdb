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

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/vlogconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// Compile-time interface assertion.
var _ transport.VlogClient = (*Transport)(nil)

// VlogClient implementation: the QRDBService Vlog* RPCs over Unix socket, issued
// through the vlogconv.Caller the gRPC and Unix transports share. The server
// handlers live in pkg/api/grpc/service_vlog.go.

// vlog returns the shared RPC caller over this transport's client.
func (t *Transport) vlog() vlogconv.Caller {
	return vlogconv.Caller{Client: t.client, MapError: mapGRPCError}
}

// VlogCreate creates a log.
func (t *Transport) VlogCreate(ctx context.Context, req *vlogwire.CreateRequest) (*vlogwire.CreateResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().Create(ctx, req)
}

// VlogList lists the database's logs.
func (t *Transport) VlogList(ctx context.Context, req *vlogwire.ListRequest) (*vlogwire.ListResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().List(ctx, req)
}

// VlogAppend appends entries to a log.
func (t *Transport) VlogAppend(ctx context.Context, req *vlogwire.AppendRequest) (*vlogwire.AppendResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().Append(ctx, req)
}

// VlogGet reads a run of a log's entries.
func (t *Transport) VlogGet(ctx context.Context, req *vlogwire.GetRequest) (*vlogwire.GetResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().Get(ctx, req)
}

// VlogProveInclusion returns an inclusion proof.
func (t *Transport) VlogProveInclusion(ctx context.Context, req *vlogwire.InclusionRequest) (*vlogwire.InclusionProof, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().ProveInclusion(ctx, req)
}

// VlogProveConsistency returns a consistency proof.
func (t *Transport) VlogProveConsistency(ctx context.Context, req *vlogwire.ConsistencyRequest) (*vlogwire.ConsistencyProof, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().ProveConsistency(ctx, req)
}

// VlogHead returns a log's head.
func (t *Transport) VlogHead(ctx context.Context, req *vlogwire.HeadRequest) (*vlogwire.Head, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().Head(ctx, req)
}

// VlogSignHead signs a log's head.
func (t *Transport) VlogSignHead(ctx context.Context, req *vlogwire.LogRequest) (*vlogwire.SignHeadResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().SignHead(ctx, req)
}

// VlogAddCosignatures stores cosignatures with the checkpoint they cover.
func (t *Transport) VlogAddCosignatures(ctx context.Context, req *vlogwire.AddCosignaturesRequest) (*vlogwire.AddCosignaturesResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().AddCosignatures(ctx, req)
}

// VlogWatchCreate starts the node's watch of another log.
func (t *Transport) VlogWatchCreate(ctx context.Context, req *vlogwire.WatchCreateRequest) (*vlog.Watch, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().WatchCreate(ctx, req)
}

// VlogWatchList lists the caller's tenant's watches.
func (t *Transport) VlogWatchList(ctx context.Context, req *vlogwire.WatchListRequest) (*vlogwire.WatchListResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().WatchList(ctx, req)
}

// VlogWatchDelete ends a watch.
func (t *Transport) VlogWatchDelete(ctx context.Context, req *vlogwire.WatchDeleteRequest) (*vlogwire.WatchDeleteResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().WatchDelete(ctx, req)
}

// VlogCosign cosigns a checkpoint of a watched log.
func (t *Transport) VlogCosign(ctx context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().Cosign(ctx, req)
}

// VlogRotateKey rotates a log's head-signing key.
func (t *Transport) VlogRotateKey(ctx context.Context, req *vlogwire.RotateKeyRequest) (*vlogwire.RotateKeyResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().RotateKey(ctx, req)
}

// VlogExpireBodies expires entry bodies before a cutoff.
func (t *Transport) VlogExpireBodies(ctx context.Context, req *vlogwire.ExpireRequest) (*vlogwire.ExpireResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.vlog().ExpireBodies(ctx, req)
}
