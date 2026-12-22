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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_IndexCreate_NameRangesRefusesSharedRanges
// (go-qrdb#2753) proves a create carrying IndexCreateOptions.NameRanges of a
// new index whose key range it shares with a held index is refused as a
// conflict naming the held index, in both directions, and publishes nothing;
// a create without the flag applies as the release before applies it; a
// name extended without ':' is no collision; a re-create of a held index is
// not refused.
func TestPebbleStateMachine_IndexCreate_NameRangesRefusesSharedRanges(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	steps := []struct {
		name       string
		nameRanges bool
		refused    bool
		names      string
	}{
		{name: "a", nameRanges: true},
		{name: "a:b", nameRanges: true, refused: true, names: `"a"`},
		{name: "ab", nameRanges: true},
		{name: "x:y", nameRanges: true},
		{name: "x", nameRanges: true, refused: true, names: `"x:y"`},
		{name: "a:c", nameRanges: false},
		{name: "a", nameRanges: true},
	}
	for i, step := range steps {
		cmd, err := protocol.EncodeIndexCreateOpts(step.name, "n", protocol.IndexCreateOptions{NameRanges: step.nameRanges})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		_, had := s.indexes[step.name]
		res := applyExtEntries(t, s, []sm.Entry{{Index: uint64(10 + i), Cmd: cmd}})[0]
		if got := isConflict(res.Data); got != step.refused {
			t.Fatalf("create %q (NameRanges %v): result %+v, refused %v, want %v", step.name, step.nameRanges, res, got, step.refused)
		}
		_, holds := s.indexes[step.name]
		if step.refused {
			if !had && holds {
				t.Fatalf("refused create %q published the index", step.name)
			}
			if !strings.Contains(string(res.Data), step.names) {
				t.Fatalf("refusal %q does not name the held index %s", res.Data, step.names)
			}
			continue
		}
		if !holds {
			t.Fatalf("create %q was applied but holds no index", step.name)
		}
	}
}
