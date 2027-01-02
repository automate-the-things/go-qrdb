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

package mvcc

import (
	"bytes"
	"errors"
	"testing"
)

// TestRebindStoredLease: a key's metadata and its revision-index change
// records carry the key's lease id through rebind; a record of no lease and
// every other kind of record keep their value and never reach rebind.
func TestRebindStoredLease(t *testing.T) {
	rebind := func(old int64) int64 {
		if old == 5 {
			return 9
		}
		return 0
	}
	noRebind := func(old int64) int64 {
		t.Errorf("rebind called with %d for a record of no lease", old)
		return old
	}
	metaKey := EncodeMetaKey([]byte("k"))
	indexKey := EncodeRevIndexKey(3, []byte("k"))

	for _, tc := range []struct {
		name  string
		lease int64
		want  int64
	}{
		{"restored lease", 5, 9},
		{"unrestored lease", 4, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RebindStoredLease(metaKey, EncodeMeta(&KeyMeta{CreateRevision: 2, ModRevision: 3, Version: 1, LeaseID: tc.lease}), rebind)
			if err != nil {
				t.Fatalf("meta: %v", err)
			}
			if want := EncodeMeta(&KeyMeta{CreateRevision: 2, ModRevision: 3, Version: 1, LeaseID: tc.want}); !bytes.Equal(got, want) {
				t.Fatalf("meta rebound = %x, want %x", got, want)
			}
			got, err = RebindStoredLease(indexKey, EncodeChangeRecord(&ChangeRecord{EventType: changeDelete, CreateRevision: 2, Version: 1, LeaseID: tc.lease}), rebind)
			if err != nil {
				t.Fatalf("change record: %v", err)
			}
			if want := EncodeChangeRecord(&ChangeRecord{EventType: changeDelete, CreateRevision: 2, Version: 1, LeaseID: tc.want}); !bytes.Equal(got, want) {
				t.Fatalf("change record rebound = %x, want %x", got, want)
			}
		})
	}

	for name, rec := range map[string]struct{ key, value []byte }{
		"unleased meta":   {metaKey, EncodeMeta(&KeyMeta{CreateRevision: 1, ModRevision: 1, Version: 1})},
		"unleased change": {indexKey, EncodeChangeRecord(&ChangeRecord{EventType: changePut, CreateRevision: 1, Version: 1})},
		"data":            {EncodeDataKey([]byte("k"), 3), EncodeValue([]byte("v"))},
		"raw":             {[]byte("plain"), []byte("value")},
		"empty key":       {nil, []byte("value")},
	} {
		if got, err := RebindStoredLease(rec.key, rec.value, noRebind); err != nil || !bytes.Equal(got, rec.value) {
			t.Fatalf("%s = %x, %v; want it unchanged", name, got, err)
		}
	}

	for name, key := range map[string][]byte{"meta": metaKey, "change record": indexKey} {
		_, err := RebindStoredLease(key, []byte("short"), noRebind)
		var se *StoreError
		var ee *EncodingError
		if !errors.As(err, &se) || !errors.As(err, &ee) {
			t.Fatalf("malformed %s: err = %v, want *StoreError wrapping *EncodingError", name, err)
		}
	}
}
