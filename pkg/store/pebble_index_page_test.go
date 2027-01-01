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
