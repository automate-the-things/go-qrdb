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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// createdIndexMatches applies an index-create command to a PebbleStateMachine,
// writes one entry under a mixed-case term, and reports how many keys a probe
// answers with.
func createdIndexMatches(t *testing.T, opts protocol.IndexCreateOptions, stored, probe string) int {
	t.Helper()
	s := openExtendedStore(t)

	cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_team", "team", opts))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: cmd}})

	idx, ok := s.indexes["by_team"]
	if !ok {
		t.Fatal("index was not created")
	}
	if err := idx.Put([]byte("member/1"), []byte(stored)); err != nil {
		t.Fatalf("index Put: %v", err)
	}

	keys, err := idx.Get([]byte(probe))
	if err != nil {
		t.Fatalf("index Get(%q): %v", probe, err)
	}
	return len(keys)
}

// TestPebbleStateMachine_IndexCreate_CaseInsensitive covers go-qrdb#34 on the
// third index-create handler in the tree. pebbleHandleIndexCreate decoded with
// the positional DecodeIndexCreate, which cannot report case-insensitivity, and
// built its index with a constructor that could not express it -- so an
// index:"case_insensitive" definition became a case-SENSITIVE index here too,
// and a lookup for "Alpha" over a stored "alpha" answered empty with a nil
// error.
func TestPebbleStateMachine_IndexCreate_CaseInsensitive(t *testing.T) {
	for _, probe := range []string{"Alpha", "alpha", "ALPHA"} {
		if got := createdIndexMatches(t,
			protocol.IndexCreateOptions{CaseInsensitive: true}, "Alpha", probe); got != 1 {
			t.Errorf("probe %q matched %d keys; want 1", probe, got)
		}
	}
	if got := createdIndexMatches(t,
		protocol.IndexCreateOptions{CaseInsensitive: true}, "Alpha", "beta"); got != 0 {
		t.Errorf("probe %q matched %d keys; want 0", "beta", got)
	}
}

// TestPebbleStateMachine_IndexCreate_DefaultIsCaseSensitive is the control and
// the polarity guard. index.IndexConfig names CaseSensitive for the DEFAULT,
// so a config left at its zero value folds case: this handler must set it, or
// every ordinary index it builds becomes case-insensitive.
func TestPebbleStateMachine_IndexCreate_DefaultIsCaseSensitive(t *testing.T) {
	if got := createdIndexMatches(t, protocol.IndexCreateOptions{}, "Alpha", "Alpha"); got != 1 {
		t.Fatalf("exact probe matched %d keys; want 1", got)
	}
	if got := createdIndexMatches(t, protocol.IndexCreateOptions{}, "Alpha", "alpha"); got != 0 {
		t.Errorf("a differently-cased probe matched %d keys on a default index; "+
			"want 0 -- the default must stay case-SENSITIVE", got)
	}
}
