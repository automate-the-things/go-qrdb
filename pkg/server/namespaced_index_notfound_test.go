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
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// missingIndexService answers every query and scan the way IndexService does
// for an index the state machine does not have: *service.IndexNotFoundError
// carrying the name it was asked for, which under the wrapper is prefixed.
type missingIndexService struct {
	service.IndexServicer
}

func (m *missingIndexService) Query(_ context.Context, indexName string, _ []byte) ([][]byte, error) {
	return nil, &service.IndexNotFoundError{Name: indexName}
}

func (m *missingIndexService) Scan(_ context.Context, indexName string, _, _ []byte) (map[string][][]byte, error) {
	return nil, &service.IndexNotFoundError{Name: indexName}
}

// TestNamespacedIndex_MissingIndexKeepsCallerName pins that a missing index
// stays *service.IndexNotFoundError through the namespace wrapper and names
// the index the caller asked for, without the internal namespace prefix.
func TestNamespacedIndex_MissingIndexKeepsCallerName(t *testing.T) {
	const prefix = "acme/sales/"
	w := newNamespacedIndexService(&missingIndexService{}, prefix)

	calls := map[string]func() error{
		"query": func() error {
			_, err := w.Query(context.Background(), "users.email", []byte("v"))
			return err
		},
		"scan": func() error {
			_, err := w.Scan(context.Background(), "users.email", nil, nil)
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := call()
			var inf *service.IndexNotFoundError
			if !errors.As(err, &inf) {
				t.Fatalf("expected *service.IndexNotFoundError, got %T: %v", err, err)
			}
			if inf.Name != "users.email" {
				t.Fatalf("Name = %q, want the caller's %q", inf.Name, "users.email")
			}
			if strings.Contains(err.Error(), prefix) {
				t.Fatalf("error leaks the namespace prefix: %v", err)
			}
		})
	}
}

// TestNamespacedIndex_UnscopeNotFoundPassesOtherErrors pins that an error
// other than a missing index is returned unchanged.
func TestNamespacedIndex_UnscopeNotFoundPassesOtherErrors(t *testing.T) {
	w := newNamespacedIndexService(&missingIndexService{}, "acme/sales/")
	other := &service.ReadError{Err: errors.New("boom")}
	if got := w.unscopeNotFound(other, "users.email"); got != other {
		t.Fatalf("unscopeNotFound changed an unrelated error: %v", got)
	}
}

// pageNamespaces is one memory MVCC engine seen through the index wrappers of
// two databases, acme/sales/ and acme/hr/.
type pageNamespaces struct {
	t         *testing.T
	host      service.Host
	sales, hr service.IndexServicer
}

func newPageNamespaces(t *testing.T) *pageNamespaces {
	t.Helper()
	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	inner := service.NewIndexService(host, 1)
	return &pageNamespaces{
		t:     t,
		host:  host,
		sales: newNamespacedIndexService(inner, "acme/sales/"),
		hr:    newNamespacedIndexService(inner, "acme/hr/"),
	}
}

func (p *pageNamespaces) propose(cmd []byte, err error) {
	p.t.Helper()
	if err != nil {
		p.t.Fatalf("encode: %v", err)
	}
	if _, err := p.host.SyncPropose(context.Background(), 1, cmd); err != nil {
		p.t.Fatalf("propose: %v", err)
	}
}

func (p *pageNamespaces) put(key, value string) {
	p.t.Helper()
	p.propose(protocol.EncodeMVCCPut([]byte(key), []byte(`{"n":"`+value+`"}`), 0))
}

// TestNamespacedIndex_Page pins that two databases page an index of one name
// apart: each sees its own records, under keys without the namespace prefix,
// and a position of one is refused by the other.
func TestNamespacedIndex_Page(t *testing.T) {
	p := newPageNamespaces(t)
	ctx := context.Background()
	for _, svc := range []service.IndexServicer{p.sales, p.hr} {
		if err := svc.CreateIndex(ctx, "by_n", "n", index.IndexConfig{CaseSensitive: true}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
	}
	for _, k := range []string{"s1", "s2", "s3"} {
		p.put("acme/sales/"+k, "v")
	}
	for _, k := range []string{"h1", "h2"} {
		p.put("acme/hr/"+k, "v")
	}

	// walk pages svc one entry at a time and returns the keys and the first
	// page's position.
	walk := func(svc service.IndexServicer) (keys []string, first []byte) {
		t.Helper()
		req := index.IndexPageRequest{IndexName: "by_n", Limit: 1}
		for pages := 0; ; pages++ {
			if pages > 5 {
				t.Fatal("the walk did not end")
			}
			page, err := svc.Page(ctx, req)
			if err != nil {
				t.Fatalf("page %d: %v", pages, err)
			}
			for _, e := range page.Entries {
				if e.Value != "v" {
					t.Errorf("entry %q has value %q, want v", e.Key, e.Value)
				}
				keys = append(keys, string(e.Key))
			}
			if first == nil {
				first = page.Position
			}
			if !page.More {
				return keys, first
			}
			req.After = page.Position
		}
	}
	salesKeys, salesPos := walk(p.sales)
	hrKeys, _ := walk(p.hr)
	if !slices.Equal(salesKeys, []string{"s1", "s2", "s3"}) {
		t.Errorf("sales pages = %v", salesKeys)
	}
	if !slices.Equal(hrKeys, []string{"h1", "h2"}) {
		t.Errorf("hr pages = %v", hrKeys)
	}

	_, err := p.hr.Page(ctx, index.IndexPageRequest{IndexName: "by_n", After: salesPos, Limit: 1})
	var pos *index.InvalidPagePositionError
	if !errors.As(err, &pos) {
		t.Fatalf("a position of another database: got %T: %v, want *index.InvalidPagePositionError", err, err)
	}
}

// TestNamespacedIndex_PageErrorsCarryNoNamespace pins that each page refusal
// keeps its type through the wrapper and names indexes as the caller does, in
// its fields and in its text.
// dedicatedIndex is the index view of a database with a shard of its own,
// over a store of its own, as the dedicated branch of resolve builds it. The
// store holds the index by_n and the records k1 to k3.
func dedicatedIndex(t *testing.T, tenantID, db string, shardID uint64) service.IndexServicer {
	t.Helper()
	p := newPageNamespaces(t)
	fence, err := newDatabaseFence(tenantID, db, "", nil)
	if err != nil {
		t.Fatalf("newDatabaseFence: %v", err)
	}
	view := fence.apply(&DatabaseServices{ShardID: shardID, Index: service.NewIndexService(p.host, 1)}, "", false).Index
	if err := view.CreateIndex(context.Background(), "by_n", "n", index.IndexConfig{CaseSensitive: true}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	for _, k := range []string{"k1", "k2", "k3"} {
		p.put(k, "v")
	}
	return view
}

// TestDedicatedIndex_PagePositionBelongsToItsDatabase pins that a page
// position of a dedicated database continues that database's walk and is
// refused by every other one with an index of the same name: another name,
// another tenant, and the same name created again on a new shard.
func TestDedicatedIndex_PagePositionBelongsToItsDatabase(t *testing.T) {
	ctx := context.Background()
	orders := dedicatedIndex(t, "acme", "orders", 7)

	var keys []string
	var first []byte
	req := index.IndexPageRequest{IndexName: "by_n", Limit: 1}
	for more := true; more; {
		if len(keys) > 3 {
			t.Fatal("the walk did not end")
		}
		page, err := orders.Page(ctx, req)
		if err != nil {
			t.Fatalf("page after %v: %v", keys, err)
		}
		for _, e := range page.Entries {
			keys = append(keys, string(e.Key))
		}
		if first == nil {
			first = page.Position
		}
		req.After, more = page.Position, page.More
	}
	if !slices.Equal(keys, []string{"k1", "k2", "k3"}) {
		t.Fatalf("pages = %v, want k1 k2 k3", keys)
	}

	others := map[string]service.IndexServicer{
		"another database": dedicatedIndex(t, "acme", "billing", 8),
		"another tenant":   dedicatedIndex(t, "globex", "orders", 9),
		"created again":    dedicatedIndex(t, "acme", "orders", 10),
	}
	for name, other := range others {
		_, err := other.Page(ctx, index.IndexPageRequest{IndexName: "by_n", After: first, Limit: 1})
		var pos *index.InvalidPagePositionError
		if !errors.As(err, &pos) || pos.IndexName != "by_n" {
			t.Errorf("%s: got %T: %v, want *index.InvalidPagePositionError", name, err, err)
		}
	}

	// A bad position hides neither a missing index nor a limit out of range.
	_, err := orders.Page(ctx, index.IndexPageRequest{IndexName: "gone", After: []byte("x"), Limit: 1})
	var inf *service.IndexNotFoundError
	if !errors.As(err, &inf) || inf.Name != "gone" {
		t.Errorf("missing index: got %T: %v", err, err)
	}
	_, err = orders.Page(ctx, index.IndexPageRequest{IndexName: "by_n", After: []byte("x")})
	var le *index.PageLimitError
	if !errors.As(err, &le) {
		t.Errorf("limit: got %T: %v", err, err)
	}
}

// TestDedicatedIndex_DefaultDatabaseHasOnePosition pins that the default
// database, reached by no name or by its own, hands out one kind of position.
func TestDedicatedIndex_DefaultDatabaseHasOnePosition(t *testing.T) {
	ctx := context.Background()
	unnamed := dedicatedIndex(t, "acme", "", 7)
	named := dedicatedIndex(t, "acme", tenant.DefaultDatabase, 7)
	page, err := unnamed.Page(ctx, index.IndexPageRequest{IndexName: "by_n", Limit: 1})
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	next, err := named.Page(ctx, index.IndexPageRequest{IndexName: "by_n", After: page.Position, Limit: 1})
	if err != nil {
		t.Fatalf("next page under the default database's name: %v", err)
	}
	if len(next.Entries) != 1 || string(next.Entries[0].Key) != "k2" {
		t.Errorf("next page = %+v, want k2", next.Entries)
	}
}

func TestNamespacedIndex_PageErrorsCarryNoNamespace(t *testing.T) {
	p := newPageNamespaces(t)
	ctx := context.Background()
	if err := p.sales.CreateIndex(ctx, "by_n", "n", index.IndexConfig{CaseSensitive: true}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	// Two indexes that share a key range, as a member that does not refuse
	// the second create leaves them: a page of one names the other.
	for _, name := range []string{"acme/sales/a", "acme/sales/a:b"} {
		p.propose(protocol.EncodeIndexCreateOpts(name, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))
	}

	page := func(name string, after []byte, limit int) error {
		t.Helper()
		_, err := p.sales.Page(ctx, index.IndexPageRequest{IndexName: name, After: after, Limit: limit})
		if err == nil {
			t.Fatalf("page of %q: no error", name)
		}
		if strings.Contains(err.Error(), "acme") {
			t.Errorf("page of %q: the error names the namespace: %v", name, err)
		}
		return err
	}

	var pos *index.InvalidPagePositionError
	if err := page("by_n", []byte("x"), 1); !errors.As(err, &pos) || pos.IndexName != "by_n" {
		t.Errorf("position: got %T: %v", err, err)
	}
	var uns *index.PageUnsupportedError
	if err := page("a", nil, 1); !errors.As(err, &uns) || uns.IndexName != "a" || !strings.Contains(uns.Reason, `index "a:b"`) {
		t.Errorf("unsupported: got %T: %v", err, err)
	}
	var inf *service.IndexNotFoundError
	if err := page("gone", nil, 1); !errors.As(err, &inf) || inf.Name != "gone" {
		t.Errorf("missing index: got %T: %v", err, err)
	}
	var le *index.PageLimitError
	if err := page("by_n", nil, 0); !errors.As(err, &le) || le.Max != index.MaxPageLimit {
		t.Errorf("limit: got %T: %v", err, err)
	}
}

// TestNamespacedIndex_NumericBoundKeepsCallerName pins that a malformed bound
// of a numeric index is refused under the caller's index name by every read
// that takes one, with its operation, value and cause.
func TestNamespacedIndex_NumericBoundKeepsCallerName(t *testing.T) {
	p := newPageNamespaces(t)
	ctx := context.Background()
	if err := p.sales.CreateIndex(ctx, "by_n", "n", index.IndexConfig{ValueType: index.IndexValueTypeNumeric}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	bad := []byte("ten")
	page := func(req index.IndexPageRequest) error {
		req.IndexName, req.Limit = "by_n", 1
		_, err := p.sales.Page(ctx, req)
		return err
	}
	_, scanErr := p.sales.Scan(ctx, "by_n", bad, nil)
	for _, tc := range []struct {
		name, op string
		err      error
	}{
		{"page start", "page start", page(index.IndexPageRequest{Start: bad})},
		{"page end", "page end", page(index.IndexPageRequest{End: bad})},
		{"scan", "scan start", scanErr},
	} {
		var bound *index.InvalidNumericBoundError
		if !errors.As(tc.err, &bound) {
			t.Errorf("%s: got %T: %v, want *index.InvalidNumericBoundError", tc.name, tc.err, tc.err)
			continue
		}
		if bound.IndexName != "by_n" || strings.Contains(tc.err.Error(), "acme") {
			t.Errorf("%s: the error names the namespace: %v", tc.name, tc.err)
		}
		if bound.Op != tc.op || string(bound.Value) != "ten" || bound.Err == nil {
			t.Errorf("%s: error = %+v, want its operation, value and cause", tc.name, bound)
		}
	}
}
