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
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// byMKeys is what by_m answers for the value v alone.
func byMKeys(t *testing.T, s *PebbleStateMachine, v string) []string {
	t.Helper()
	got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_m", Start: []byte(v), End: []byte(v + "\x00")})
	if err != nil {
		t.Fatalf("by_m scan of %q: %v", v, err)
	}
	var keys []string
	for _, ks := range got.(map[string][][]byte) {
		for _, k := range ks {
			keys = append(keys, string(k))
		}
	}
	slices.Sort(keys)
	return keys
}

// A put ahead of a revised rebuild of by_n in the same Update also
// maintains by_m, an index the rebuild does not touch: when the rebuild
// fails, the put's by_m entry is abandoned with the put, and a retry
// indexes it as a healthy replica does (Codex P1, PR #2711).
func TestPebbleStateMachine_FailedRebuildDropsOtherIndexWrites(t *testing.T) {
	earlier := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true})
	other := sm.Entry{Index: 11, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_m", "m", protocol.IndexCreateOptions{KeyOrder: true}))}
	body, err := json.Marshal(map[string]string{"n": "zz", "m": "mm"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	put := sm.Entry{Index: 12, Cmd: mustEncode(kv.EncodePut([]byte("doc/9"), body))}
	rebuild := keyOrderCreate(13, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})

	s := openExtendedStore(t)
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), earlier, other))
	wantAnswers := storeAnswers(t, s)

	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	err = s.Update(context.Background(), []sm.Entry{put, rebuild}, make([]sm.Result, 2))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}
	if got := byMKeys(t, s, "mm"); len(got) != 0 {
		t.Fatalf("by_m after the failed Update answers %v for the abandoned put, want none", got)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("by_n after the failed Update = %v, want %v", got, wantAnswers)
	}

	if err := s.Update(context.Background(), []sm.Entry{put, rebuild}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("Update retried: %v", err)
	}
	if got := byMKeys(t, s, "mm"); !slices.Equal(got, []string{"doc/9"}) {
		t.Fatalf("by_m after the retry answers %v, want [doc/9]", got)
	}
	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), earlier, other, put, rebuild))
	if got, want := storeAnswers(t, s), storeAnswers(t, healthy); !sameKeyOrderAnswers(got, want) {
		t.Fatalf("by_n after the retry = %v, want the healthy replica's %v", got, want)
	}
}

// A leased put, or a put detaching a key from its lease, ahead of a revised
// rebuild that fails changes the lessor's binding in memory only: the failed
// Update restores the lessor, so the retry persists the binding, which a
// reopen then reads back (Codex P1, PR #2711).
func TestPebbleStateMachine_FailedRebuildRestoresLeaseBindings(t *testing.T) {
	for _, tc := range []struct {
		name        string
		leasedFirst bool
	}{
		{name: "leased put"},
		{name: "lease-detaching put", leasedFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newStrictReviewStore(t)
			grant, err := protocol.EncodeLeaseGrant(60)
			leaseID := int64(r.apply(mvccEntry(t, 1, grant, err))[0].Value)
			before, want := lease.NoLease, leaseID
			if tc.leasedFirst {
				before, want = leaseID, lease.NoLease
			}
			first, err := protocol.EncodeMVCCPut([]byte("doc/9"), recordOf(t, "l"), before)
			r.apply(append(keyOrderPuts(t, 2), mvccEntry(t, 8, first, err))...)
			r.apply(keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true}))

			cmd, err := protocol.EncodeMVCCPut([]byte("doc/9"), recordOf(t, "l"), want)
			put := mvccEntry(t, 11, cmd, err)
			rebuild := keyOrderCreate(12, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})

			putFailed := errors.New("put failed")
			orig := backfillPutHook
			backfillPutHook = func([]byte) error { return putFailed }
			err = r.s.Update(context.Background(), []sm.Entry{put, rebuild}, make([]sm.Result, 2))
			backfillPutHook = orig
			if !errors.Is(err, putFailed) {
				t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
			}
			if got := r.s.lessor.LeaseOf([]byte("doc/9")); got != before {
				t.Fatalf("binding of doc/9 after the failed Update = %d, want the committed %d", got, before)
			}

			r.apply(put, rebuild)
			if got := r.s.lessor.LeaseOf([]byte("doc/9")); got != want {
				t.Fatalf("binding of doc/9 after the retry = %d, want %d", got, want)
			}
			r.reopen()
			if got := r.s.lessor.LeaseOf([]byte("doc/9")); got != want {
				t.Fatalf("binding of doc/9 after a reopen = %d, want %d", got, want)
			}
		})
	}
}
