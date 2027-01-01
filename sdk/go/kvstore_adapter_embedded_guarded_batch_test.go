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

package sdk_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/mvcchost"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// TestKVStoreAdapter_HasGuardedBatch_OverAnEmbeddedTransportWithoutTransactionService
// pins that the adapter does not report a guarded batch over an embedded
// transport built without WithTransactionService: the transport has
// ExecuteTransaction, but every call refuses with a NilServiceError, so a
// credential store over it is refused at construction (#1796).
func TestKVStoreAdapter_HasGuardedBatch_OverAnEmbeddedTransportWithoutTransactionService(t *testing.T) {
	tr, err := embedded.New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	adapter, err := sdk.NewKVStoreAdapter(tr, tr)
	if err != nil {
		t.Fatalf("NewKVStoreAdapter: %v", err)
	}
	reporter, ok := adapter.(kvstore.GuardedBatchReporter)
	if !ok {
		t.Fatal("the KV store adapter does not implement kvstore.GuardedBatchReporter")
	}
	if reporter.HasGuardedBatch() {
		t.Error("HasGuardedBatch = true over an embedded transport without a transaction service, want false")
	}
	if _, err := credentials.NewKVStore(adapter); !errors.Is(err, credentials.ErrStoreNotAtomic) {
		t.Errorf("credentials.NewKVStore error = %v, want ErrStoreNotAtomic", err)
	}
}

// TestKVStoreAdapter_GuardedBatch_OverAnEmbeddedTransportWithoutTransactionService
// pins that the adapter refuses the batch HasGuardedBatch says it does not
// have, before sending it: PutAllIfAllUnchanged returns
// ErrAtomicWriteUnsupported rather than the transport's NilServiceError,
// so a DAO unit of work's guarded commit over it reports
// *sdk.DAOAtomicBatchUnsupportedError and writes nothing (#2568).
func TestKVStoreAdapter_GuardedBatch_OverAnEmbeddedTransportWithoutTransactionService(t *testing.T) {
	ctx := context.Background()
	host := mvcchost.New(t)
	tr, err := embedded.New(
		sdk.NewKVService(host, mvcchost.ShardID),
		sdk.NewAdminService(host),
		embedded.WithIndexService(sdk.NewServiceIndexService(host, mvcchost.ShardID)),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	adapter, err := sdk.NewKVStoreAdapter(tr, tr)
	if err != nil {
		t.Fatalf("NewKVStoreAdapter: %v", err)
	}
	batch, ok := adapter.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		t.Fatal("the KV store adapter does not implement kvstore.MultiGuardedBatchKVStore")
	}
	applied, err := batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "k", Value: nil}},
		[]kvstore.KV{{Key: "k", Value: []byte("v")}})
	if applied || !errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		t.Fatalf("PutAllIfAllUnchanged = (%v, %v), want (false, ErrAtomicWriteUnsupported)", applied, err)
	}
	var nilSvc *embedded.NilServiceError
	if errors.As(err, &nilSvc) {
		t.Fatalf("PutAllIfAllUnchanged error = %v, the transport's NilServiceError; want the refusal before dispatch", err)
	}

	members, err := sdk.NewDAO(adapter, "uow-embedded-members", func() *reexportMember { return &reexportMember{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	uow := sdk.NewDAOUnitOfWork(adapter)
	if err := sdk.RegisterDAOSaveIfAbsent(uow, members, &reexportMember{ID: 7, Name: "ada"}); err != nil {
		t.Fatalf("RegisterDAOSaveIfAbsent: %v", err)
	}
	var unsupported *sdk.DAOAtomicBatchUnsupportedError
	if err := uow.Commit(ctx); !errors.As(err, &unsupported) {
		t.Fatalf("Commit = %v (%T), want *sdk.DAOAtomicBatchUnsupportedError", err, err)
	}
	var notFound sdk.DAONotFoundError
	if got, err := members.Get(ctx, 7); !errors.As(err, &notFound) {
		t.Fatalf("Get after the refused commit = (%+v, %v), want DAONotFoundError", got, err)
	}
}
