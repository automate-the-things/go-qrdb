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

package auth_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// failingGetKV is a store whose reads fail, the way a store that lost
// quorum fails them.
type failingGetKV struct {
	*soMemKV
}

var errSOStoreRead = errors.New("store read failed")

func (f *failingGetKV) Get(context.Context, string) ([]byte, error) {
	return nil, errSOStoreRead
}

func newSOAuthOn(t *testing.T, store kvstore.KVStore) *auth.SOAuthenticator {
	t.Helper()
	a, err := auth.NewSOAuthenticator(store, &soNoopAudit{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewSOAuthenticator: %v", err)
	}
	return a
}

func TestSOPINCommitted_ReportsCommitState(t *testing.T) {
	ctx := context.Background()
	a := newSOAuthOn(t, newSOMemKV())

	if _, err := a.SOPINCommitted(ctx, ""); !errors.Is(err, auth.ErrSOPINEmptyTenant) {
		t.Fatalf("empty tenant: err = %v, want ErrSOPINEmptyTenant", err)
	}
	got, err := a.SOPINCommitted(ctx, "t1")
	if err != nil || got {
		t.Fatalf("before SetSOPIN: (%v, %v), want (false, nil)", got, err)
	}
	if err := a.SetSOPIN(ctx, "t1", auth.SealTestPIN(t, []byte("correct horse battery"))); err != nil {
		t.Fatalf("SetSOPIN: %v", err)
	}
	got, err = a.SOPINCommitted(ctx, "t1")
	if err != nil || !got {
		t.Fatalf("after SetSOPIN: (%v, %v), want (true, nil)", got, err)
	}
	if got, _ := a.SOPINCommitted(ctx, "t2"); got {
		t.Fatalf("another tenant reported committed")
	}
}

func TestSOPINReads_StoreErrorIsOperationError(t *testing.T) {
	ctx := context.Background()
	a := newSOAuthOn(t, &failingGetKV{soMemKV: newSOMemKV()})
	record, err := auth.HashSOPIN([]byte("correct horse battery"))
	if err != nil {
		t.Fatalf("HashSOPIN: %v", err)
	}

	checks := map[string]error{}
	_, checks["SOPINCommitted"] = a.SOPINCommitted(ctx, "t1")
	_, checks["SOPINRecordMatches"] = a.SOPINRecordMatches(ctx, "t1", record)
	// CommitSOPINRecord reads nothing: its once-only check is the store's
	// conditional create (TestCommitSOPINRecord_ConcurrentCommitHasOneWinner).

	for name, err := range checks {
		var opErr *auth.OperationError
		if !errors.As(err, &opErr) {
			t.Fatalf("%s: err = %v, want *OperationError", name, err)
		}
		if !errors.Is(err, errSOStoreRead) {
			t.Fatalf("%s: err = %v does not wrap the store error", name, err)
		}
	}
}
