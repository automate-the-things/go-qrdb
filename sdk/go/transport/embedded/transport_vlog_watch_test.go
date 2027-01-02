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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	logtest "github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

func TestVlogWatches_RoundTrip(t *testing.T) {
	tr, ctx := vlogTransport(t)
	vlogtest.RunWatches(ctx, t, tr)
}

// TestVlogWatches_BelongToOneTenant: a context of a second tenant neither
// sees, deletes nor cosigns under the watch of the first.
func TestVlogWatches_BelongToOneTenant(t *testing.T) {
	tr, acme := vlogTransport(t)
	globex := tenant.WithTenantID(context.Background(), "globex")
	log := logtest.NewLog(t, "log.example.com", "a")
	if _, err := tr.VlogWatchCreate(acme, &vlogwire.WatchCreateRequest{
		Origin: log.Origin, LogKeyName: logtest.LogKeyName, LogKeys: [][]byte{log.PublicKey()},
		Cosigners: []vlog.WatchCosigner{{Name: "node.example.com"}},
	}); err != nil {
		t.Fatalf("VlogWatchCreate: %v", err)
	}
	cosign := &vlogwire.CosignRequest{Checkpoint: log.Checkpoint(t, 1)}
	var absent *vlog.WatchNotFoundError
	if _, err := tr.VlogCosign(globex, cosign); !errors.As(err, &absent) {
		t.Fatalf("VlogCosign by another tenant = %v, want *vlog.WatchNotFoundError", err)
	}
	if _, err := tr.VlogWatchDelete(globex, &vlogwire.WatchDeleteRequest{Origin: log.Origin}); !errors.As(err, &absent) {
		t.Fatalf("VlogWatchDelete by another tenant = %v, want *vlog.WatchNotFoundError", err)
	}
	if list, err := tr.VlogWatchList(globex, &vlogwire.WatchListRequest{}); err != nil || len(list.Watches) != 0 {
		t.Fatalf("VlogWatchList by another tenant = %+v, %v; want none", list, err)
	}
	if _, err := tr.VlogCosign(acme, cosign); err != nil {
		t.Fatalf("VlogCosign: %v", err)
	}
}
