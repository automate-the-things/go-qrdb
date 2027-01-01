//go:build !integration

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

package statemachine

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// noReadIndexManager fails the test when a lookup reads the index.
type noReadIndexManager struct {
	mockIndexManager
	t *testing.T
}

func (m *noReadIndexManager) Query(string, []byte) ([][]byte, error) {
	m.t.Error("a refused page queried the index")
	return nil, nil
}

func (m *noReadIndexManager) Scan(string, []byte, []byte) (map[string][][]byte, error) {
	m.t.Error("a refused page scanned the index")
	return nil, nil
}

// TestLookupIndex_PageRefused proves the kv, regular and fast state machines
// answer an index page with a typed refusal, with and without an index
// manager, and never read the index for it (SPEC row index-paging).
func TestLookupIndex_PageRefused(t *testing.T) {
	ctx := context.Background()
	im := &noReadIndexManager{t: t}
	kvBare, kvIndexed := newTestKVSM(), newTestKVSM(WithKVIndexManager(im))
	fastBare, _ := newTestFSM()
	fastIndexed, _ := newTestFSM(WithIndexManager(im))
	regularBare, regularIndexed := newRegularWithIndex(nil), newRegularWithIndex(im)

	req := index.IndexPageRequest{IndexName: "by_team", Limit: 10}
	for _, tc := range []struct {
		name          string
		bare, indexed func() (interface{}, error)
	}{
		{
			"kv",
			func() (interface{}, error) { return kvBare.Lookup(req) },
			func() (interface{}, error) { return kvIndexed.Lookup(req) },
		},
		{
			"regular",
			func() (interface{}, error) { return regularBare.Lookup(ctx, req) },
			func() (interface{}, error) { return regularIndexed.Lookup(ctx, req) },
		},
		{
			"fast",
			func() (interface{}, error) { return fastBare.Lookup(ctx, req) },
			func() (interface{}, error) { return fastIndexed.Lookup(ctx, req) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.bare()
			var notConfigured *ServiceNotConfiguredError
			if !errors.As(err, &notConfigured) || notConfigured.Service != "index" || got != nil {
				t.Errorf("page with no index manager = %v, %v; want ServiceNotConfiguredError for index", got, err)
			}

			got, err = tc.indexed()
			var unsupported *index.PageUnsupportedError
			if !errors.As(err, &unsupported) || got != nil {
				t.Fatalf("page with an index manager = %v, %v; want *index.PageUnsupportedError", got, err)
			}
			if unsupported.IndexName != req.IndexName || unsupported.Reason == "" {
				t.Errorf("refusal = %+v; want index %q and a reason", unsupported, req.IndexName)
			}
		})
	}
}
