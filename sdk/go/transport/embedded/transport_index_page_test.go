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

package embedded

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newIndexPageTransport returns the stack a composer wires for an embedded
// node: memory storage, MVCC engine, local backend, KV and index services.
func newIndexPageTransport(t *testing.T, opts ...Option) *Transport {
	t.Helper()
	stg := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() {
		_ = eng.Close(context.Background())
		_ = stg.Close()
	})
	host := backend.NewLocalBackend(eng)
	opts = append([]Option{WithIndexService(service.NewIndexService(host, 1))}, opts...)
	tr, err := New(service.NewKVService(host, 1), service.NewAdminService(host), opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return tr
}

// putIndexed stores a record whose indexed field n holds value.
func putIndexed(t *testing.T, tr *Transport, key, value string) {
	t.Helper()
	if err := tr.Put(context.Background(), key, []byte(`{"n":"`+value+`"}`)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

// TestIndexPage_Embedded drives IndexPage over a real MVCC engine: the walk,
// its bounds, the permission it runs under and each refusal by type (SPEC row
// index-paging).
func TestIndexPage_Embedded(t *testing.T) {
	ctx := context.Background()
	tr := newIndexPageTransport(t)
	if err := tr.IndexCreate(ctx, "by_n", "n", transport.IndexConfig{}); err != nil {
		t.Fatalf("IndexCreate: %v", err)
	}
	// Ten records over three values, put in reverse of the walk's order.
	for i := 9; i >= 0; i-- {
		putIndexed(t, tr, fmt.Sprintf("doc-%d", i), fmt.Sprintf("v%d", i%3))
	}
	standing := []string{
		"v0/doc-0", "v0/doc-3", "v0/doc-6", "v0/doc-9",
		"v1/doc-1", "v1/doc-4", "v1/doc-7",
		"v2/doc-2", "v2/doc-5", "v2/doc-8",
	}

	// walk reads every page of req through read, calling between after each
	// page that has a next one.
	walk := func(t *testing.T, req index.IndexPageRequest, read func(index.IndexPageRequest) (*index.Page, error), between func(page int)) []string {
		t.Helper()
		var got []string
		for n := 0; n <= len(standing)+1; n++ {
			page, err := read(req)
			if err != nil {
				t.Fatalf("page %d: %v", n, err)
			}
			if len(page.Entries) > req.Limit {
				t.Fatalf("page %d holds %d entries, over its limit of %d", n, len(page.Entries), req.Limit)
			}
			for _, e := range page.Entries {
				got = append(got, e.Value+"/"+string(e.Key))
			}
			if !page.More {
				return got
			}
			req.After = page.Position
			between(n)
		}
		t.Fatal("the walk did not end")
		return nil
	}
	direct := func(req index.IndexPageRequest) (*index.Page, error) { return tr.IndexPage(ctx, req) }
	dispatched := func(req index.IndexPageRequest) (*index.Page, error) {
		var page *index.Page
		err := tr.Request(ctx, "IndexPage", &req, &page)
		return page, err
	}
	quiet := func(int) {}

	t.Run("walk", func(t *testing.T) {
		putIndexed(t, tr, "gone", "v9")
		got := walk(t, index.IndexPageRequest{IndexName: "by_n", Limit: 3}, direct, func(n int) {
			// A put behind the position and a delete ahead of it.
			putIndexed(t, tr, fmt.Sprintf("new-%d", n), "a")
			if n == 0 {
				if err := tr.Delete(ctx, "gone"); err != nil {
					t.Fatalf("Delete: %v", err)
				}
			}
		})
		if !slices.Equal(got, standing) {
			t.Fatalf("the walk returned %v, want %v", got, standing)
		}
	})

	t.Run("bounds and dispatch", func(t *testing.T) {
		req := index.IndexPageRequest{IndexName: "by_n", Start: []byte("v1"), End: []byte("v2"), Limit: 2}
		if got := walk(t, req, dispatched, quiet); !slices.Equal(got, standing[4:7]) {
			t.Fatalf("[v1, v2) returned %v, want %v", got, standing[4:7])
		}
	})

	t.Run("dispatch refusals", func(t *testing.T) {
		for _, bad := range []any{nil, "IndexPage", (*index.IndexPageRequest)(nil)} {
			var ire *InvalidRequestError
			if err := tr.Request(ctx, "IndexPage", bad, nil); !errors.As(err, &ire) {
				t.Errorf("request %T: err = %v (%T), want *InvalidRequestError", bad, err, err)
			}
		}
		var le *index.PageLimitError
		if err := tr.Request(ctx, "IndexPage", &index.IndexPageRequest{IndexName: "by_n"}, nil); !errors.As(err, &le) {
			t.Errorf("err = %v (%T), want *index.PageLimitError", err, err)
		}
	})

	t.Run("limit refused", func(t *testing.T) {
		for _, limit := range []int{-1, 0, index.MaxPageLimit + 1} {
			_, err := tr.IndexPage(ctx, index.IndexPageRequest{IndexName: "by_n", Limit: limit})
			var le *index.PageLimitError
			if !errors.As(err, &le) || le.Limit != limit || le.Max != index.MaxPageLimit {
				t.Errorf("limit %d: err = %v (%T), want *index.PageLimitError", limit, err, err)
			}
		}
	})

	t.Run("position refused", func(t *testing.T) {
		_, err := tr.IndexPage(ctx, index.IndexPageRequest{IndexName: "by_n", After: []byte("no position"), Limit: 1})
		var pos *index.InvalidPagePositionError
		if !errors.As(err, &pos) || pos.IndexName != "by_n" {
			t.Fatalf("err = %v (%T), want *index.InvalidPagePositionError for by_n", err, err)
		}
	})

	t.Run("unsupported refused", func(t *testing.T) {
		other := newIndexPageTransport(t)
		if err := other.IndexCreate(ctx, "by_n", "n", transport.IndexConfig{}); err != nil {
			t.Fatalf("IndexCreate: %v", err)
		}
		// One value, and a key that extends the other with a zero byte: the
		// index does not store the two in key order.
		putIndexed(t, other, "k", "v")
		putIndexed(t, other, "k\x00", "v")
		_, err := other.IndexPage(ctx, index.IndexPageRequest{IndexName: "by_n", Limit: 5})
		var uns *index.PageUnsupportedError
		if !errors.As(err, &uns) || uns.IndexName != "by_n" || uns.Reason == "" {
			t.Fatalf("err = %v (%T), want *index.PageUnsupportedError for by_n with a reason", err, err)
		}
	})

	t.Run("missing index", func(t *testing.T) {
		_, err := tr.IndexPage(ctx, index.IndexPageRequest{IndexName: "absent", Limit: 1})
		var inf *transport.IndexNotFoundError
		if !errors.As(err, &inf) || inf.Name != "absent" {
			t.Fatalf("err = %v (%T), want *transport.IndexNotFoundError for absent", err, err)
		}
	})

	t.Run("nil service refused", func(t *testing.T) {
		_, err := newExtTransport(t).IndexPage(ctx, index.IndexPageRequest{IndexName: "by_n", Limit: 1})
		var nse *NilServiceError
		if !errors.As(err, &nse) || nse.Service != "IndexServicer" {
			t.Fatalf("err = %v (%T), want *NilServiceError for IndexServicer", err, err)
		}
	})

	t.Run("index:scan required", func(t *testing.T) {
		caller := ctxFor(&auth.Identity{Subject: "reader", TenantID: "acme"})
		// The refused caller holds every other index permission.
		for _, tc := range []struct {
			name    string
			perms   []permission.Permission
			allowed bool
		}{
			{"without", []permission.Permission{permission.IndexCreate, permission.IndexDrop, permission.IndexQuery, permission.IndexList}, false},
			{"with", []permission.Permission{permission.IndexCreate, permission.IndexScan}, true},
		} {
			guarded := newIndexPageTransport(t, WithAuthMiddleware(
				authmw.New(grantOnlyAuthz(tc.perms...), authmw.WithRoleResolver(authtest.BuiltInRoles(t)))))
			if err := guarded.IndexCreate(caller, "by_n", "n", transport.IndexConfig{}); err != nil {
				t.Fatalf("%s: IndexCreate: %v", tc.name, err)
			}
			_, err := guarded.IndexPage(caller, index.IndexPageRequest{IndexName: "by_n", Limit: 1})
			if tc.allowed && err != nil {
				t.Errorf("%s index:scan: %v", tc.name, err)
			}
			if !tc.allowed && !errors.Is(err, auth.ErrUnauthorized) {
				t.Errorf("%s index:scan: err = %v (%T), want the typed permission denial", tc.name, err, err)
			}
		}
	})
}
