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

package mcp

import (
	"context"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// Compile-time interface assertion.
var _ transport.VlogClient = (*Transport)(nil)

// vlogTool calls a qrdb_vlog_* tool with req's vlogwire JSON as its
// arguments and decodes the vlogwire result. The tools are data-plane, so
// callTool carries the transport's database. isNil is the caller's nil check
// on its typed request, which an interface parameter cannot make.
func vlogTool[Res any](t *Transport, ctx context.Context, method, tool string, req any, isNil bool) (*Res, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if isNil {
		return nil, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	args, err := wire.EncodeArgs(req)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	text, err := t.callTool(ctx, tool, args)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	var res Res
	if err := json.Unmarshal([]byte(text), &res); err != nil {
		return nil, &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: err}}
	}
	return &res, nil
}

// VlogCreate creates a log. Calls the qrdb_vlog_create tool.
func (t *Transport) VlogCreate(ctx context.Context, req *vlogwire.CreateRequest) (*vlogwire.CreateResult, error) {
	return vlogTool[vlogwire.CreateResult](t, ctx, "VlogCreate", "qrdb_vlog_create", req, req == nil)
}

// VlogList lists the database's logs. Calls the qrdb_vlog_list tool.
func (t *Transport) VlogList(ctx context.Context, req *vlogwire.ListRequest) (*vlogwire.ListResult, error) {
	if req == nil {
		req = &vlogwire.ListRequest{}
	}
	return vlogTool[vlogwire.ListResult](t, ctx, "VlogList", "qrdb_vlog_list", req, false)
}

// VlogAppend appends entries to a log. Calls the qrdb_vlog_append tool.
func (t *Transport) VlogAppend(ctx context.Context, req *vlogwire.AppendRequest) (*vlogwire.AppendResult, error) {
	return vlogTool[vlogwire.AppendResult](t, ctx, "VlogAppend", "qrdb_vlog_append", req, req == nil)
}

// VlogGet reads a run of a log's entries. Calls the qrdb_vlog_get tool.
func (t *Transport) VlogGet(ctx context.Context, req *vlogwire.GetRequest) (*vlogwire.GetResult, error) {
	return vlogTool[vlogwire.GetResult](t, ctx, "VlogGet", "qrdb_vlog_get", req, req == nil)
}

// VlogProveInclusion returns an inclusion proof. Calls the qrdb_vlog_prove_inclusion tool.
func (t *Transport) VlogProveInclusion(ctx context.Context, req *vlogwire.InclusionRequest) (*vlogwire.InclusionProof, error) {
	return vlogTool[vlogwire.InclusionProof](t, ctx, "VlogProveInclusion", "qrdb_vlog_prove_inclusion", req, req == nil)
}

// VlogProveConsistency returns a consistency proof. Calls the qrdb_vlog_prove_consistency tool.
func (t *Transport) VlogProveConsistency(ctx context.Context, req *vlogwire.ConsistencyRequest) (*vlogwire.ConsistencyProof, error) {
	return vlogTool[vlogwire.ConsistencyProof](t, ctx, "VlogProveConsistency", "qrdb_vlog_prove_consistency", req, req == nil)
}

// VlogHead returns a log's head. Calls the qrdb_vlog_head tool.
func (t *Transport) VlogHead(ctx context.Context, req *vlogwire.HeadRequest) (*vlogwire.Head, error) {
	return vlogTool[vlogwire.Head](t, ctx, "VlogHead", "qrdb_vlog_head", req, req == nil)
}

// VlogSignHead signs a log's head. Calls the qrdb_vlog_sign_head tool.
func (t *Transport) VlogSignHead(ctx context.Context, req *vlogwire.LogRequest) (*vlogwire.SignHeadResult, error) {
	return vlogTool[vlogwire.SignHeadResult](t, ctx, "VlogSignHead", "qrdb_vlog_sign_head", req, req == nil)
}

// VlogAddCosignatures stores cosignatures with the checkpoint they cover. Calls the qrdb_vlog_add_cosignatures tool.
func (t *Transport) VlogAddCosignatures(ctx context.Context, req *vlogwire.AddCosignaturesRequest) (*vlogwire.AddCosignaturesResult, error) {
	return vlogTool[vlogwire.AddCosignaturesResult](t, ctx, "VlogAddCosignatures", "qrdb_vlog_add_cosignatures", req, req == nil)
}

// VlogWatchCreate starts the node's watch of another log. Calls
// the qrdb_vlog_watch_create tool.
func (t *Transport) VlogWatchCreate(ctx context.Context, req *vlogwire.WatchCreateRequest) (*vlog.Watch, error) {
	return vlogTool[vlog.Watch](t, ctx, "VlogWatchCreate", "qrdb_vlog_watch_create", req, req == nil)
}

// VlogWatchList lists the caller's tenant's watches. Calls
// the qrdb_vlog_watch_list tool.
func (t *Transport) VlogWatchList(ctx context.Context, req *vlogwire.WatchListRequest) (*vlogwire.WatchListResult, error) {
	return vlogTool[vlogwire.WatchListResult](t, ctx, "VlogWatchList", "qrdb_vlog_watch_list", req, req == nil)
}

// VlogWatchDelete ends a watch. Calls
// the qrdb_vlog_watch_delete tool.
func (t *Transport) VlogWatchDelete(ctx context.Context, req *vlogwire.WatchDeleteRequest) (*vlogwire.WatchDeleteResult, error) {
	return vlogTool[vlogwire.WatchDeleteResult](t, ctx, "VlogWatchDelete", "qrdb_vlog_watch_delete", req, req == nil)
}

// VlogCosign cosigns a checkpoint of a watched log. Calls
// the qrdb_vlog_cosign tool.
func (t *Transport) VlogCosign(ctx context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	return vlogTool[vlogwire.CosignResult](t, ctx, "VlogCosign", "qrdb_vlog_cosign", req, req == nil)
}

// VlogRotateKey rotates a log's head-signing key. Calls the qrdb_vlog_rotate_key tool.
func (t *Transport) VlogRotateKey(ctx context.Context, req *vlogwire.RotateKeyRequest) (*vlogwire.RotateKeyResult, error) {
	return vlogTool[vlogwire.RotateKeyResult](t, ctx, "VlogRotateKey", "qrdb_vlog_rotate_key", req, req == nil)
}

// VlogExpireBodies expires entry bodies before a cutoff. Calls the qrdb_vlog_expire_bodies tool.
func (t *Transport) VlogExpireBodies(ctx context.Context, req *vlogwire.ExpireRequest) (*vlogwire.ExpireResult, error) {
	return vlogTool[vlogwire.ExpireResult](t, ctx, "VlogExpireBodies", "qrdb_vlog_expire_bodies", req, req == nil)
}
