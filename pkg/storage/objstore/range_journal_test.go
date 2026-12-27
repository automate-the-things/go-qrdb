// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objstore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TestBatch_DeleteRangeFaultIsReplayedWhole pins that a commit the provider
// failed after its journal was published is completed with its whole range
// delete -- direct and hashed names, and the keys the batch wrote before it --
// and not only the range's first key (go-qrdb#3137).
func TestBatch_DeleteRangeFaultIsReplayedWhole(t *testing.T) {
	long := patterned(directThreshold()+1, 'n')
	cases := map[string]struct {
		replay func(t *testing.T, e *Engine, settings map[string]string) *Engine
		want   [][]byte
	}{
		"next Set": {
			replay: func(t *testing.T, e *Engine, _ map[string]string) *Engine {
				require.NoError(t, e.Set([]byte("zz"), []byte("1")))
				return e
			},
			want: [][]byte{[]byte("z"), []byte("zz")},
		},
		"reopen": {
			replay: func(t *testing.T, e *Engine, settings map[string]string) *Engine {
				require.NoError(t, e.Close())
				reopened, err := New("local", settings)
				require.NoError(t, err)
				return reopened
			},
			want: [][]byte{[]byte("z")},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			settings := map[string]string{"path": t.TempDir()}
			e, err := New("local", settings)
			require.NoError(t, err)
			defer func() { _ = e.Close() }()
			for _, k := range [][]byte{[]byte("a"), []byte("b"), long, []byte("z")} {
				require.NoError(t, e.Set(k, []byte("1")))
			}

			b := e.Batch()
			require.NoError(t, b.Set([]byte("c"), []byte("batch")))
			require.NoError(t, b.DeleteRange([]byte("a"), []byte("z")))
			healthy := e.store
			e.store = &faultStore{Storage: healthy, deleteFails: true}
			require.ErrorIs(t, b.Commit(), errProvider)
			e.store = healthy

			replayed := tc.replay(t, e, settings)
			defer func() { _ = replayed.Close() }()
			assert.Equal(t, tc.want, sortedKeys(t, replayed))
			_, err = replayed.journal.Get(journalName)
			assert.True(t, notFound(err), "journal left after the replay (err=%v)", err)
		})
	}
}

// TestBatch_DeleteRangeRefusedBeforeJournal covers the two refusals a range
// delete can meet before the journal is published: the listing failing and an
// inverted range. Neither may leave a journal or apply part of the batch.
func TestBatch_DeleteRangeRefusedBeforeJournal(t *testing.T) {
	cases := map[string]struct {
		start, end string
		listFails  bool
		want       error
	}{
		"listing fails":  {start: "a", end: "z", listFails: true, want: errProvider},
		"inverted range": {start: "z", end: "a", want: storage.ErrInvalidRange},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e, fs := newFaultEngine(t)
			require.NoError(t, e.Set([]byte("a"), []byte("1")))
			fs.listFails[hashedPrefix] = tc.listFails

			require.ErrorIs(t, e.commitBufferedOps([]storage.BufferedOp{
				{Key: []byte("new"), Value: []byte("v")},
				{Key: []byte(tc.start), RangeEnd: []byte(tc.end), Deleted: true, Range: true},
			}), tc.want)

			fs.listFails[hashedPrefix] = false
			assert.False(t, e.journalPending.Load(), "nothing was published, so nothing is pending")
			_, err := fs.Storage.Get(journalName)
			assert.True(t, notFound(err), "journal published for a refused batch (err=%v)", err)
			assert.Equal(t, [][]byte{[]byte("a")}, sortedKeys(t, e))
		})
	}
}
