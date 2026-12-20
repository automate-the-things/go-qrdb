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

package sdk_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
)

// newNoTransactionServiceREST returns a REST transport connected to a node
// that is healthy and answers every other call, POST /tx included, with 501:
// a remote store without a transaction service.
func newNoTransactionServiceREST(t *testing.T) *rest.Transport {
	t.Helper()
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"healthy"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotImplemented)
		_, _ = w.Write([]byte(`{"error":"service: transaction service not configured"}`))
	}))
	t.Cleanup(hs.Close)
	tr, err := rest.New(transport.WithAddress(hs.URL))
	if err != nil {
		t.Fatalf("rest.New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// TestKVStoreAdapter_GuardedBatch_RemoteWithoutTransactionService pins that
// a remote node whose /tx answers 501 is reported as the store lacking an
// atomic batch: PutAllIfAllUnchanged returns
// *kvstore.GuardedBatchUnsupportedError (matching ErrAtomicWriteUnsupported)
// with the transport's refusal as its cause, so a DAO unit of work's commit
// reports *sdk.DAOAtomicBatchUnsupportedError (#2568).
func TestKVStoreAdapter_GuardedBatch_RemoteWithoutTransactionService(t *testing.T) {
	ctx := context.Background()
	tr := newNoTransactionServiceREST(t)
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
	var unsupported *kvstore.GuardedBatchUnsupportedError
	if applied || !errors.As(err, &unsupported) || !errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		t.Fatalf("PutAllIfAllUnchanged = (%v, %v (%T)), want (false, *kvstore.GuardedBatchUnsupportedError)", applied, err, err)
	}
	var cause *transport.CapabilityUnsupportedError
	if !errors.As(err, &cause) {
		t.Fatalf("PutAllIfAllUnchanged error = %v, want the transport's CapabilityUnsupportedError kept as its cause", err)
	}

	members, err := sdk.NewDAO(adapter, "uow-remote-members", func() *reexportMember { return &reexportMember{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	uow := sdk.NewDAOUnitOfWork(adapter)
	if err := sdk.RegisterDAOSaveIfAbsent(uow, members, &reexportMember{ID: 7, Name: "ada"}); err != nil {
		t.Fatalf("RegisterDAOSaveIfAbsent: %v", err)
	}
	var daoUnsupported *sdk.DAOAtomicBatchUnsupportedError
	commitErr := uow.Commit(ctx)
	if !errors.As(commitErr, &daoUnsupported) || !errors.As(commitErr, &cause) {
		t.Fatalf("Commit = %v (%T), want *sdk.DAOAtomicBatchUnsupportedError wrapping the transport refusal", commitErr, commitErr)
	}
}
