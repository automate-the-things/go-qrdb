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
