//go:build !integration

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
