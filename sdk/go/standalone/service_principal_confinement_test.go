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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The embedded transport serves the shard that holds the service principals. A
// login trusts what they say, so no data-plane verb reaches a record, a name's
// claim or a certificate's, in the system store or under a tenant's namespace.
func TestEmbedded_ServicePrincipalRecordsUnreachable(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	// Named as raw strings, so a drift in the guard's constants fails here.
	var keys []string
	for _, namespace := range []string{"", "system/", "acme/"} {
		keys = append(keys,
			namespace+"__sys:service_principals/id/acme/1",
			namespace+"__sys:service_principal_idx/name/acme/billing",
			namespace+"__sys:service_principal_idx/certificate/acme/a1/billing")
	}
	raw := service.NewKVService(srv.localBackend, serverDefaultShardID)
	for _, key := range keys {
		if err := raw.Put(ctx, key, []byte("held")); err != nil {
			t.Fatalf("seeding %q directly: %v", key, err)
		}
	}
	client := srv.Client()
	refused := func(verb, key string, err error) {
		t.Helper()
		var confined *service.HardConfinedKeyError
		if !errors.As(err, &confined) {
			t.Errorf("%s of %q: error %v (%T), want *service.HardConfinedKeyError", verb, key, err, err)
		}
	}
	for _, key := range keys {
		_, err := client.KV().Get(ctx, key)
		refused("get", key, err)
		refused("put", key, client.KV().Put(ctx, key, []byte("forged")))
		refused("delete", key, client.KV().Delete(ctx, key))
		_, err = client.KV().Scan(ctx, key[:len(key)-1])
		refused("scan", key, err)
		_, err = client.MVCC().GetRevision(ctx, key)
		refused("get revision", key, err)
		op := transport.Op{Type: transport.OpPut, Key: []byte(key), Value: []byte("forged")}
		_, err = client.Batch().ExecuteBatch(ctx, []transport.Op{op})
		refused("batch", key, err)
		_, err = client.Transaction().ExecuteTransaction(ctx, &transport.TransactionRequest{SuccessOps: []transport.Op{op}})
		refused("transaction", key, err)
		_, err = client.Watch().Watch(ctx, key, transport.WatchOptions{})
		refused("watch", key, err)
	}

	resp, err := client.MVCC().Range(ctx, []byte(""), []byte("\xff"), transport.RangeOptions{})
	if err != nil {
		t.Fatalf(`MVCC().Range("", "\xff"): %v`, err)
	}
	for _, kv := range resp.Kvs {
		for _, key := range keys {
			if string(kv.Key) == key {
				t.Errorf("a range over every key returned %q", key)
			}
		}
	}
	for _, key := range keys {
		if got, err := raw.Get(ctx, key); err != nil || string(got) != "held" {
			t.Errorf("raw readback of %q = %q, %v; want the seed unchanged", key, got, err)
		}
	}
}
