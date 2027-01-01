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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// Compile-time interface assertion.
var _ transport.VlogClient = (*Transport)(nil)

// VlogClient implementation: calls service.LogService in-process and answers
// the sdk/go/transport/vlogwire shapes the network transports put on the wire. No
// request names a tenant, so the service confines each to the caller's.

// vlogAdmit admits and authorizes method and returns the log service.
func (t *Transport) vlogAdmit(ctx context.Context, method string, req any) (context.Context, service.LogService, error) {
	ctx, err := t.admit(ctx, method)
	if err != nil {
		return nil, nil, err
	}
	if err := t.authorize(ctx, method); err != nil {
		return nil, nil, err
	}
	if req == nil {
		return nil, nil, &NilRequestError{Method: method}
	}
	if t.logSvc == nil {
		return nil, nil, &NilServiceError{Service: "LogService"}
	}
	return ctx, t.logSvc, nil
}

// vlogDatabase is the database the transport's requests name.
func (t *Transport) vlogDatabase() string {
	if t.logDatabase == "" {
		return transport.DefaultDatabaseScope
	}
	return t.logDatabase
}

// vlogRef names log within the transport's database.
func (t *Transport) vlogRef(log string) service.LogRef {
	return service.LogRef{Database: t.vlogDatabase(), Log: log}
}

// VlogCreate creates a log.
func (t *Transport) VlogCreate(ctx context.Context, req *vlogwire.CreateRequest) (*vlogwire.CreateResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogCreate", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.CreateLog(ctx, &service.CreateLogRequest{
		LogRef:            t.vlogRef(req.Log),
		Origin:            req.Origin,
		VerifierKeys:      req.VerifierKeys,
		AllowExpireBodies: req.AllowExpireBodies,
		SigningKeyType:    req.SigningKeyType,
		Cosigners:         req.Cosigners,
		CosignThreshold:   req.CosignThreshold,
	})
	if err != nil {
		return nil, translateError(err)
	}
	return vlogwire.Create(resp.ID, resp.Key), nil
}

// VlogList lists the logs of the transport's database.
func (t *Transport) VlogList(ctx context.Context, _ *vlogwire.ListRequest) (*vlogwire.ListResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogList", struct{}{})
	if err != nil {
		return nil, err
	}
	resp, err := svc.ListLogs(ctx, &service.ListLogsRequest{Database: t.vlogDatabase()})
	if err != nil {
		return nil, translateError(err)
	}
	return vlogwire.List(resp.Logs), nil
}

// VlogAppend appends entries to a log.
func (t *Transport) VlogAppend(ctx context.Context, req *vlogwire.AppendRequest) (*vlogwire.AppendResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogAppend", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.Append(ctx, &service.AppendRequest{LogRef: t.vlogRef(req.Log), Entries: req.Entries})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.AppendResult{FirstIndex: resp.FirstIndex, Count: resp.Count}, nil
}

// VlogGet reads a run of a log's entries.
func (t *Transport) VlogGet(ctx context.Context, req *vlogwire.GetRequest) (*vlogwire.GetResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogGet", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.GetEntries(ctx, &service.GetEntriesRequest{LogRef: t.vlogRef(req.Log), From: req.From, Limit: req.Limit})
	if err != nil {
		return nil, translateError(err)
	}
	return vlogwire.Get(resp.Entries), nil
}

// VlogProveInclusion returns the RFC 9162 inclusion proof of a leaf.
func (t *Transport) VlogProveInclusion(ctx context.Context, req *vlogwire.InclusionRequest) (*vlogwire.InclusionProof, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogProveInclusion", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.ProveInclusion(ctx, &service.InclusionRequest{LogRef: t.vlogRef(req.Log), Index: req.Index, Size: req.Size})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.InclusionProof{Index: resp.Index, Size: resp.Size, Hashes: resp.Hashes}, nil
}

// VlogProveConsistency returns the RFC 9162 consistency proof between two
// tree sizes.
func (t *Transport) VlogProveConsistency(ctx context.Context, req *vlogwire.ConsistencyRequest) (*vlogwire.ConsistencyProof, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogProveConsistency", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.ProveConsistency(ctx, &service.ConsistencyRequest{LogRef: t.vlogRef(req.Log), Size1: req.Size1, Size2: req.Size2})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.ConsistencyProof{Size1: resp.Size1, Size2: resp.Size2, Hashes: resp.Hashes}, nil
}

// VlogHead returns a log's current head, the checkpoint asked for and the
// report on its cosignatures.
func (t *Transport) VlogHead(ctx context.Context, req *vlogwire.HeadRequest) (*vlogwire.Head, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogHead", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.Head(ctx, &service.HeadRequest{LogRef: t.vlogRef(req.Log), Cosigned: req.Cosigned})
	if err != nil {
		return nil, translateError(err)
	}
	return vlogwire.HeadOf(resp.Head, resp.Report), nil
}

// VlogSignHead signs a log's current head.
func (t *Transport) VlogSignHead(ctx context.Context, req *vlogwire.LogRequest) (*vlogwire.SignHeadResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogSignHead", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.SignHead(ctx, &service.SignHeadRequest{LogRef: t.vlogRef(req.Log)})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.SignHeadResult{Head: resp.Head, Checkpoint: resp.Checkpoint}, nil
}

// VlogAddCosignatures stores cosignatures with the checkpoint they cover.
func (t *Transport) VlogAddCosignatures(ctx context.Context, req *vlogwire.AddCosignaturesRequest) (*vlogwire.AddCosignaturesResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogAddCosignatures", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.AddCosignatures(ctx, &service.AddCosignaturesRequest{LogRef: t.vlogRef(req.Log), Checkpoint: req.Checkpoint})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.AddCosignaturesResult{Checkpoint: resp.Checkpoint, Report: vlogwire.Report(resp.Report)}, nil
}

// VlogWatchCreate starts the node's watch of another log.
func (t *Transport) VlogWatchCreate(ctx context.Context, req *vlogwire.WatchCreateRequest) (*vlog.Watch, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogWatchCreate", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	w, err := svc.CreateWatch(ctx, &service.CreateWatchRequest{Watch: req.Watch()})
	if err != nil {
		return nil, translateError(err)
	}
	return w, nil
}

// VlogWatchList lists the caller's tenant's watches.
func (t *Transport) VlogWatchList(ctx context.Context, req *vlogwire.WatchListRequest) (*vlogwire.WatchListResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogWatchList", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	watches, err := svc.ListWatches(ctx, &service.ListWatchesRequest{})
	if err != nil {
		return nil, translateError(err)
	}
	return vlogwire.WatchList(watches), nil
}

// VlogWatchDelete ends a watch.
func (t *Transport) VlogWatchDelete(ctx context.Context, req *vlogwire.WatchDeleteRequest) (*vlogwire.WatchDeleteResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogWatchDelete", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	if err := svc.DeleteWatch(ctx, &service.DeleteWatchRequest{Origin: req.Origin}); err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.WatchDeleteResult{}, nil
}

// VlogCosign cosigns a checkpoint of a watched log.
func (t *Transport) VlogCosign(ctx context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogCosign", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.Cosign(ctx, &service.CosignRequest{Checkpoint: req.Checkpoint, OldSize: req.OldSize, Consistency: req.Consistency})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.CosignResult{Signatures: resp.Signatures}, nil
}

// VlogRotateKey rotates a log's head-signing key.
func (t *Transport) VlogRotateKey(ctx context.Context, req *vlogwire.RotateKeyRequest) (*vlogwire.RotateKeyResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogRotateKey", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.RotateKey(ctx, &service.RotateKeyRequest{LogRef: t.vlogRef(req.Log), SigningKeyType: req.SigningKeyType})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.RotateKeyResult{Key: vlogwire.Key(resp.Key)}, nil
}

// VlogExpireBodies removes the bodies of the entries before a cutoff.
func (t *Transport) VlogExpireBodies(ctx context.Context, req *vlogwire.ExpireRequest) (*vlogwire.ExpireResult, error) {
	ctx, svc, err := t.vlogAdmit(ctx, "VlogExpireBodies", nilIfNil(req))
	if err != nil {
		return nil, err
	}
	resp, err := svc.ExpireBodies(ctx, &service.ExpireBodiesRequest{LogRef: t.vlogRef(req.Log), Cutoff: req.Cutoff})
	if err != nil {
		return nil, translateError(err)
	}
	return &vlogwire.ExpireResult{Expired: resp.Expired}, nil
}

// nilIfNil turns a typed nil request pointer into an untyped nil, so
// vlogAdmit's nil check sees it.
func nilIfNil[T any](req *T) any {
	if req == nil {
		return nil
	}
	return req
}
