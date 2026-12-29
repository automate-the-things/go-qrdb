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

package standalone

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The service principal records sit on the shard the client's KV serves. Each
// verb on one is audited, so the client reaches a record only through those
// verbs: no KV call, range, transaction or batch reads or changes a record or
// its name.
func TestEmbedded_ServicePrincipalRecordsUnreachable(t *testing.T) {
	ctx := sdk.ContextWithTenant(context.Background(), "acme")
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendMemory, AuditTrail: filepath.Join(t.TempDir(), "audit.ndjson")})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	client := srv.Client()
	created, err := client.ServicePrincipals().CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}

	const recordPrefix, namePrefix = "__sys:service_principals/", "__sys:service_principal_idx/"
	raw := service.NewKVService(srv.localBackend, serverDefaultShardID)
	held := map[string][]byte{}
	for _, prefix := range []string{recordPrefix, namePrefix} {
		pairs, err := raw.Scan(ctx, prefix)
		if err != nil || len(pairs) != 1 {
			t.Fatalf("the store holds %d keys under %q (%v), want one", len(pairs), prefix, err)
		}
		for key, value := range pairs {
			held[key] = []byte(string(value))
		}
	}

	refused := func(what, key string, err error) {
		t.Helper()
		var confined *service.HardConfinedKeyError
		if !errors.As(err, &confined) {
			t.Errorf("%s of %q = %v, want *service.HardConfinedKeyError", what, key, err)
		}
	}
	for key := range held {
		_, err := client.KV().Get(ctx, key)
		refused("get", key, err)
		refused("put", key, client.KV().Put(ctx, key, []byte("forged")))
		refused("delete", key, client.KV().Delete(ctx, key))
		for what, op := range map[string]transport.Op{
			"get":    {Type: transport.OpGet, Key: []byte(key)},
			"put":    {Type: transport.OpPut, Key: []byte(key), Value: []byte("forged")},
			"delete": {Type: transport.OpDelete, Key: []byte(key)},
		} {
			_, err := client.Transaction().ExecuteTransaction(ctx, &transport.TransactionRequest{SuccessOps: []transport.Op{op}})
			refused("transaction "+what, key, err)
			_, err = client.Batch().ExecuteBatch(ctx, []transport.Op{op})
			refused("batch "+what, key, err)
		}
		_, err = client.Transaction().ExecuteTransaction(ctx, &transport.TransactionRequest{
			Compares: []transport.Compare{{Key: []byte(key)}},
		})
		refused("transaction compare", key, err)
	}

	resp, err := client.MVCC().Range(ctx, []byte(""), []byte("\xff"), transport.RangeOptions{})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	for _, kv := range resp.Kvs {
		if strings.HasPrefix(string(kv.Key), "__sys:service_principal") {
			t.Errorf("a range over every key returned %q", kv.Key)
		}
	}

	for key, want := range held {
		if got, err := raw.Get(ctx, key); err != nil || string(got) != string(want) {
			t.Errorf("%q = %q, %v after the refusals, want it unchanged", key, got, err)
		}
	}
	if got, err := client.ServicePrincipals().GetServicePrincipal(ctx, created.ID); err != nil || got.Name != "billing" {
		t.Errorf("the audited read = %+v, %v, want the record", got, err)
	}
	if err := client.ServicePrincipals().DeleteServicePrincipal(ctx, created.ID); err != nil {
		t.Errorf("the audited delete = %v", err)
	}
}
