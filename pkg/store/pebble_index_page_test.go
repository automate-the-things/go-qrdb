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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_Lookup_IndexPageRefused proves a page request over an
// existing index is refused by type, naming the index, and one over a missing
// index says the index does not exist (SPEC row index-paging).
func TestPebbleStateMachine_Lookup_IndexPageRefused(t *testing.T) {
	s := openExtendedStore(t)
	create := mustEncode(protocol.EncodeIndexCreateOpts("by_team", "team", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: create}})

	got, err := s.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_team", Limit: 10})
	var unsupported *index.PageUnsupportedError
	if !errors.As(err, &unsupported) || got != nil {
		t.Fatalf("page of by_team = %v, %v; want *index.PageUnsupportedError", got, err)
	}
	if unsupported.IndexName != "by_team" || unsupported.Reason == "" {
		t.Errorf("refusal = %+v; want index by_team and a reason", unsupported)
	}

	got, err = s.Lookup(context.Background(), index.IndexPageRequest{IndexName: "missing", Limit: 10})
	var notFound *index.NotFoundError
	if !errors.As(err, &notFound) || got != nil {
		t.Fatalf("page of a missing index = %v, %v; want *index.NotFoundError", got, err)
	}
	if notFound.Name != "missing" {
		t.Errorf("not found names %q; want missing", notFound.Name)
	}
}
