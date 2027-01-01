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

//go:build qrdb_vlog

package vlogtest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	logtest "github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// RunWatches makes the server a cosigner of a log it does not hold: create a
// watch, cosign the log's checkpoint and one that extends it, be refused with
// the signed size for one that names another old size, list the watch with the
// last checkpoint it signed, delete it, and be refused without it.
func RunWatches(ctx context.Context, t *testing.T, c transport.VlogClient) {
	t.Helper()
	log := logtest.NewLog(t, "log.example.com/other", "a", "b", "c")

	watch, err := c.VlogWatchCreate(ctx, &vlogwire.WatchCreateRequest{
		Origin: log.Origin, LogKeyName: logtest.LogKeyName, LogKeys: [][]byte{log.PublicKey()},
		Cosigners: []vlog.WatchCosigner{{Name: "node.example.com"}, {Name: "node.example.com/ed25519", Type: vlog.SignatureEd25519}},
	})
	if err != nil {
		t.Fatalf("VlogWatchCreate: %v", err)
	}
	if watch.Origin != log.Origin || watch.Signed || len(watch.Cosigners) != 2 || watch.Cosigners[0].Type != "ml-dsa-44" || watch.Cosigners[1].Type != vlog.SignatureEd25519 {
		t.Fatalf("VlogWatchCreate = %+v, want an unsigned watch with an ml-dsa-44 and an ed25519 key", watch)
	}

	cosign := func(size, old uint64) error {
		t.Helper()
		req := &vlogwire.CosignRequest{Checkpoint: log.Checkpoint(t, size), OldSize: old}
		if old > 0 {
			req.Consistency = log.Consistency(t, old, size)
		}
		res, err := c.VlogCosign(ctx, req)
		if err == nil {
			logtest.VerifyCosigned(t, *watch, req.Checkpoint, res.Signatures)
		}
		return err
	}
	if err := cosign(1, 0); err != nil {
		t.Fatalf("VlogCosign of the first checkpoint: %v", err)
	}
	if err := cosign(3, 1); err != nil {
		t.Fatalf("VlogCosign of a checkpoint that extends it: %v", err)
	}
	var stale *vlog.StaleCheckpointError
	if err := cosign(3, 2); !errors.As(err, &stale) || stale.Size != 3 {
		t.Fatalf("VlogCosign from another size = %v (%T), want *vlog.StaleCheckpointError with size 3", err, err)
	}

	list, err := c.VlogWatchList(ctx, &vlogwire.WatchListRequest{})
	if err != nil || len(list.Watches) != 1 || list.Watches[0].Origin != log.Origin || !list.Watches[0].Signed || list.Watches[0].Size != 3 || len(list.Watches[0].Root) == 0 {
		t.Fatalf("VlogWatchList = %+v, %v; want the watch at size 3", list, err)
	}

	if _, err := c.VlogWatchDelete(ctx, &vlogwire.WatchDeleteRequest{Origin: log.Origin}); err != nil {
		t.Fatalf("VlogWatchDelete: %v", err)
	}
	if list, err = c.VlogWatchList(ctx, &vlogwire.WatchListRequest{}); err != nil || len(list.Watches) != 0 {
		t.Fatalf("VlogWatchList after the delete = %+v, %v; want none", list, err)
	}
	if err := cosign(3, 3); err == nil {
		t.Fatal("VlogCosign without the watch was answered")
	}
}
