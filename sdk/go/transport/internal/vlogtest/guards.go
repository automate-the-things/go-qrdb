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

// Package vlogtest is the VlogClient suite every SDK transport runs: Run
// drives a log through every method against a real server, and RunGuards
// holds the refusals a client makes before anything reaches the wire. One
// suite keeps the transports answering the same values.
package vlogtest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// RunGuards requires that open refuses every nil request with a
// RequestError naming the method around a NilRequestError, and that closed,
// a transport already closed, refuses every method with a ClosedError.
func RunGuards(t *testing.T, open, closed transport.VlogClient) {
	t.Helper()
	ctx := context.Background()
	for method, err := range calls(ctx, open, true) {
		var re *transport.RequestError
		var nre *transport.NilRequestError
		if !errors.As(err, &re) || re.Method != method || !errors.As(err, &nre) {
			t.Errorf("%s(nil): err = %v, want RequestError{%s, NilRequestError}", method, err, method)
		}
	}
	for method, err := range calls(ctx, closed, false) {
		var ce *transport.ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s on a closed transport: err = %v, want ClosedError", method, err)
		}
	}
}

// calls drives every method that takes a request, with a nil one when nilReq
// is set, and returns each call's error by method. VlogList is driven only
// with a request: its request has no fields, so nil means the same.
func calls(ctx context.Context, c transport.VlogClient, nilReq bool) map[string]error {
	out := map[string]error{}
	if nilReq {
		_, out["VlogCreate"] = c.VlogCreate(ctx, nil)
		_, out["VlogAppend"] = c.VlogAppend(ctx, nil)
		_, out["VlogGet"] = c.VlogGet(ctx, nil)
		_, out["VlogProveInclusion"] = c.VlogProveInclusion(ctx, nil)
		_, out["VlogProveConsistency"] = c.VlogProveConsistency(ctx, nil)
		_, out["VlogHead"] = c.VlogHead(ctx, nil)
		_, out["VlogSignHead"] = c.VlogSignHead(ctx, nil)
		_, out["VlogAddCosignatures"] = c.VlogAddCosignatures(ctx, nil)
		_, out["VlogRotateKey"] = c.VlogRotateKey(ctx, nil)
		_, out["VlogExpireBodies"] = c.VlogExpireBodies(ctx, nil)
		_, out["VlogWatchCreate"] = c.VlogWatchCreate(ctx, nil)
		_, out["VlogWatchList"] = c.VlogWatchList(ctx, nil)
		_, out["VlogWatchDelete"] = c.VlogWatchDelete(ctx, nil)
		_, out["VlogCosign"] = c.VlogCosign(ctx, nil)
		return out
	}
	_, out["VlogCreate"] = c.VlogCreate(ctx, &vlogwire.CreateRequest{Log: "l"})
	_, out["VlogList"] = c.VlogList(ctx, &vlogwire.ListRequest{})
	_, out["VlogAppend"] = c.VlogAppend(ctx, &vlogwire.AppendRequest{Log: "l"})
	_, out["VlogGet"] = c.VlogGet(ctx, &vlogwire.GetRequest{Log: "l"})
	_, out["VlogProveInclusion"] = c.VlogProveInclusion(ctx, &vlogwire.InclusionRequest{Log: "l"})
	_, out["VlogProveConsistency"] = c.VlogProveConsistency(ctx, &vlogwire.ConsistencyRequest{Log: "l"})
	_, out["VlogHead"] = c.VlogHead(ctx, &vlogwire.HeadRequest{Log: "l"})
	_, out["VlogSignHead"] = c.VlogSignHead(ctx, &vlogwire.LogRequest{Log: "l"})
	_, out["VlogAddCosignatures"] = c.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{Log: "l"})
	_, out["VlogRotateKey"] = c.VlogRotateKey(ctx, &vlogwire.RotateKeyRequest{Log: "l"})
	_, out["VlogExpireBodies"] = c.VlogExpireBodies(ctx, &vlogwire.ExpireRequest{Log: "l"})
	_, out["VlogWatchCreate"] = c.VlogWatchCreate(ctx, &vlogwire.WatchCreateRequest{Origin: "o"})
	_, out["VlogWatchList"] = c.VlogWatchList(ctx, &vlogwire.WatchListRequest{})
	_, out["VlogWatchDelete"] = c.VlogWatchDelete(ctx, &vlogwire.WatchDeleteRequest{Origin: "o"})
	_, out["VlogCosign"] = c.VlogCosign(ctx, &vlogwire.CosignRequest{Checkpoint: []byte("note")})
	return out
}
