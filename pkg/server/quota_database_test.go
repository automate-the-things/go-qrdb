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

package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	sizedTenant = "acme"
	sizedLimit  = 100
)

// sizedDatabases returns a function that resolves a database of a tenant whose
// databases are limited to sizedLimit bytes each, and the accountant.
func sizedDatabases(t *testing.T, storageLimit int64) (func(db string) *DatabaseServices, *quota.Accountant) {
	t.Helper()
	acct, _ := newTestAccountant(t, nil)
	reg, ok := NewRESTServiceRegistry(NewDatabaseServiceRegistry("default"), nil, tenantid.System,
		withQuotaAccountant(acct)).(*restServiceRegistry)
	if !ok {
		t.Fatal("NewRESTServiceRegistry did not return a *restServiceRegistry")
	}
	info := &tenant.TenantInfo{ID: sizedTenant, Quotas: &quota.Quotas{
		MaxStorageBytes:      new(storageLimit),
		MaxDatabaseSizeBytes: new(int64(sizedLimit)),
	}}
	return func(db string) *DatabaseServices {
		kv := newMockKVService()
		return reg.applyQuota(&DatabaseServices{
			Name:        db,
			KV:          kv,
			Batch:       &countingBatch{},
			Transaction: &countingTxService{},
			TimeSeries:  &countingTS{},
			Vector:      &countingVec{},
			Collection:  service.NewCollectionService(kv),
		}, sizedTenant, info)
	}, acct
}

// sizedWrites writes more than half of sizedLimit, and less than all of it,
// through each engine. n makes the written key a new one.
var sizedWrites = []struct {
	engine string
	write  func(ctx context.Context, s *DatabaseServices, n string) error
}{
	{"key-value", func(ctx context.Context, s *DatabaseServices, n string) error {
		return s.KV.Put(ctx, "k"+n, make([]byte, 60))
	}},
	{"batch", func(ctx context.Context, s *DatabaseServices, _ string) error {
		_, err := s.Batch.Execute(ctx, []service.Op{putOp(60)})
		return err
	}},
	{"transaction", func(ctx context.Context, s *DatabaseServices, _ string) error {
		_, err := s.Transaction.Execute(ctx, nil, []service.Op{putOp(60)}, nil)
		return err
	}},
	{"collection", func(ctx context.Context, s *DatabaseServices, n string) error {
		if _, err := s.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "c" + n}); err != nil {
			return err
		}
		_, err := s.Collection.InsertDocument(ctx, &service.InsertDocumentRequest{
			Database: "db", Collection: "c" + n,
			Document: map[string]interface{}{"v": strings.Repeat("x", 55)},
		})
		return err
	}},
	{"time-series", func(ctx context.Context, s *DatabaseServices, _ string) error {
		return s.TimeSeries.Write(ctx, strings.Repeat("m", 55), 1, time.Unix(1, 0), nil)
	}},
	{"vector", func(ctx context.Context, s *DatabaseServices, _ string) error {
		_, err := s.Vector.UpsertVector(ctx, &service.UpsertVectorRequest{Vector: make([]float32, 15)})
		return err
	}},
}

// requireDatabaseFull fails the test unless err refuses a write for the size
// of its database.
func requireDatabaseFull(t *testing.T, err error) {
	t.Helper()
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceDatabaseSizeBytes || exceeded.Limit != sizedLimit {
		t.Fatalf("write above the database's limit = %v, want *quota.ExceededError for database_size_bytes", err)
	}
}

func TestDatabaseSize_WriteAboveTheLimitRefused(t *testing.T) {
	for _, tc := range sizedWrites {
		t.Run(tc.engine, func(t *testing.T) {
			open, acct := sizedDatabases(t, 10*sizedLimit)
			if err := tc.write(t.Context(), open("one"), "1"); err != nil {
				t.Fatalf("write below the limit: %v", err)
			}
			used := acct.Usage(sizedTenant)
			if used <= 0 {
				t.Fatalf("the tenant's account holds %d bytes after a write", used)
			}
			requireDatabaseFull(t, tc.write(t.Context(), open("one"), "2"))
			if got := acct.Usage(sizedTenant); got != used {
				t.Fatalf("the refused write left the tenant's account at %d, want %d", got, used)
			}
		})
	}
}

func TestDatabaseSize_HeldWithoutAStorageLimit(t *testing.T) {
	open, acct := sizedDatabases(t, -1)
	if err := open("one").KV.Put(t.Context(), "a", make([]byte, 60)); err != nil {
		t.Fatalf("write below the limit: %v", err)
	}
	requireDatabaseFull(t, open("one").KV.Put(t.Context(), "b", make([]byte, 60)))
	if got := acct.Usage(sizedTenant); got != 0 {
		t.Fatalf("a tenant without a storage limit has %d bytes counted", got)
	}
}

func TestDatabaseSize_TenantRefusalReservesNothing(t *testing.T) {
	open, _ := sizedDatabases(t, 50)
	var exceeded *quota.ExceededError
	err := open("one").KV.Put(t.Context(), "a", make([]byte, 60))
	if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceStorageBytes {
		t.Fatalf("write above the tenant's limit = %v, want a storage refusal", err)
	}
	acct := open("one").KV.(*quotaKVService).acct.(databaseAccount)
	if err := acct.acct.ReserveDatabase(sizedTenant, acct.database, sizedLimit, sizedLimit); err != nil {
		t.Fatalf("the refused write is counted on the database: %v", err)
	}
}

func TestDatabaseSize_AnotherDatabaseStillWrites(t *testing.T) {
	for _, tc := range sizedWrites {
		t.Run(tc.engine, func(t *testing.T) {
			open, _ := sizedDatabases(t, 10*sizedLimit)
			if err := tc.write(t.Context(), open("one"), "1"); err != nil {
				t.Fatalf("write below the limit: %v", err)
			}
			requireDatabaseFull(t, tc.write(t.Context(), open("one"), "2"))
			if err := tc.write(t.Context(), open("two"), "1"); err != nil {
				t.Fatalf("write to another database: %v", err)
			}
		})
	}
}

func TestDatabaseSize_DeleteFreesRoom(t *testing.T) {
	open, _ := sizedDatabases(t, 10*sizedLimit)
	one := open("one")
	if err := one.KV.Put(t.Context(), "a", make([]byte, 60)); err != nil {
		t.Fatalf("write below the limit: %v", err)
	}
	requireDatabaseFull(t, one.KV.Put(t.Context(), "b", make([]byte, 60)))
	if err := one.KV.Delete(t.Context(), "a"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := one.KV.Put(t.Context(), "b", make([]byte, 60)); err != nil {
		t.Fatalf("write after the delete: %v", err)
	}
}
