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

package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_Lookup_IndexPageRefused proves a page request over an
// existing index is refused by type, naming the index, and one over a missing
// index says the index does not exist (SPEC row index-paging). The refusal of
// a text index in the older encoding names the encoding it is recorded at; an
// ordered text index and a numeric one have none to name.
func TestPebbleStateMachine_Lookup_IndexPageRefused(t *testing.T) {
	s := openExtendedStore(t)
	const encoding = "recorded at encoding version 0"
	for i, tc := range []struct {
		name          string
		opts          protocol.IndexCreateOptions
		namesEncoding bool
	}{
		{"by_team", protocol.IndexCreateOptions{}, true},
		{"by_team_ordered", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}, false},
		{"by_age", protocol.IndexCreateOptions{Numeric: true}, false},
	} {
		create := mustEncode(protocol.EncodeIndexCreateOpts(tc.name, "team", tc.opts))
		applyExtEntries(t, s, []sm.Entry{{Index: uint64(i + 1), Cmd: create}})

		got, err := s.Lookup(context.Background(), index.IndexPageRequest{IndexName: tc.name, Limit: 10})
		var unsupported *index.PageUnsupportedError
		if !errors.As(err, &unsupported) || got != nil {
			t.Fatalf("page of %s = %v, %v; want *index.PageUnsupportedError", tc.name, got, err)
		}
		if unsupported.IndexName != tc.name || unsupported.Reason == "" {
			t.Errorf("refusal = %+v; want index %s and a reason", unsupported, tc.name)
		}
		if strings.Contains(unsupported.Reason, encoding) != tc.namesEncoding {
			t.Errorf("page of %s: reason %q; names %q = %v, want %v", tc.name, unsupported.Reason, encoding, !tc.namesEncoding, tc.namesEncoding)
		}
	}

	got, err := s.Lookup(context.Background(), index.IndexPageRequest{IndexName: "missing", Limit: 10})
	var notFound *index.NotFoundError
	if !errors.As(err, &notFound) || got != nil {
		t.Fatalf("page of a missing index = %v, %v; want *index.NotFoundError", got, err)
	}
	if notFound.Name != "missing" {
		t.Errorf("not found names %q; want missing", notFound.Name)
	}
}
