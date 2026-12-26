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

// This file imports nothing under go-qrdb/pkg: it is the embedder's view
// (go-qrdb#928), wiring the embedded transport's IndexServicer from sdk/go
// alone.

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/mvcchost"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// newIndexedClient builds an SDK client over an embedded transport whose
// IndexServicer comes from sdk.NewServiceIndexService over a real MVCC host.
func newIndexedClient(t *testing.T) (*sdk.Client, *embedded.Transport) {
	t.Helper()
	host := mvcchost.New(t)
	tr, err := embedded.New(
		sdk.NewKVService(host, mvcchost.ShardID),
		sdk.NewAdminService(host),
		embedded.WithIndexService(sdk.NewServiceIndexService(host, mvcchost.ShardID)),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, tr
}

// The re-exports are aliases, not new types: a value of either name is a value
// of the other, and the constructor alias has the service constructor's
// signature.
var (
	_ service.IndexServicer                                                           = sdk.ServiceIndexServicer(nil)
	_ sdk.ServiceIndexServicer                                                        = service.IndexServicer(nil)
	_ func(service.Host, uint64, ...service.IndexServiceOption) service.IndexServicer = sdk.NewServiceIndexService
)

func TestNewServiceIndexService_CreateAndListThroughEmbeddedClient(t *testing.T) {
	client, _ := newIndexedClient(t)
	ctx := context.Background()

	if err := client.Index().IndexCreate(ctx, "by-email", "email", transport.IndexConfig{}); err != nil {
		t.Fatalf("IndexCreate: %v", err)
	}
	resp, err := client.Index().IndexList(ctx)
	if err != nil {
		t.Fatalf("IndexList: %v", err)
	}
	if len(resp.Names) != 1 || resp.Names[0] != "by-email" {
		t.Fatalf("IndexList = %v, want [by-email]", resp.Names)
	}
}

func TestNewServiceIndexService_QueryFindsAnIndexedDocument(t *testing.T) {
	client, tr := newIndexedClient(t)
	ctx := context.Background()

	if err := client.Index().IndexCreate(ctx, "by-email", "email", transport.IndexConfig{}); err != nil {
		t.Fatalf("IndexCreate: %v", err)
	}
	if err := tr.Put(ctx, "users/1", []byte(`{"email":"a@example.com"}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	resp, err := client.Index().IndexQuery(ctx, "by-email", "a@example.com")
	if err != nil {
		t.Fatalf("IndexQuery: %v", err)
	}
	if len(resp.Keys) != 1 || resp.Keys[0] != "users/1" {
		t.Fatalf("IndexQuery keys = %v, want [users/1]", resp.Keys)
	}
}

func TestNewServiceIndexService_WithoutItTheEmbeddedIndexRefuses(t *testing.T) {
	host := mvcchost.New(t)
	tr, err := embedded.New(sdk.NewKVService(host, mvcchost.ShardID), sdk.NewAdminService(host))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	err = tr.IndexCreate(context.Background(), "by-email", "email", transport.IndexConfig{})
	var nilSvc *embedded.NilServiceError
	if !errors.As(err, &nilSvc) || nilSvc.Service != "IndexServicer" {
		t.Fatalf("IndexCreate without an IndexServicer = %v, want NilServiceError{IndexServicer}", err)
	}
}
