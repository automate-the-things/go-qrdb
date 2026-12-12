package mvcc

import (
	"bytes"
	"testing"
)

// TestRebindStoredLease: a key's metadata and its revision-index change
// records carry the key's lease id through rebind; a record of no lease and
// every other kind of record keep their value.
func TestRebindStoredLease(t *testing.T) {
	rebind := func(old int64) int64 {
		if old == 5 {
			return 9
		}
		return 0
	}
	meta := EncodeMeta(&KeyMeta{CreateRevision: 2, ModRevision: 3, Version: 1, LeaseID: 5})
	got, err := RebindStoredLease(EncodeMetaKey([]byte("k")), meta, rebind)
	if err != nil {
		t.Fatalf("meta: %v", err)
	}
	if m, err := DecodeMeta(got); err != nil || m.LeaseID != 9 || m.ModRevision != 3 || m.Version != 1 {
		t.Fatalf("meta rebound = %+v, %v; want lease 9, the rest kept", m, err)
	}

	rec := EncodeChangeRecord(&ChangeRecord{EventType: changePut, CreateRevision: 2, Version: 1, LeaseID: 4})
	got, err = RebindStoredLease(EncodeRevIndexKey(3, []byte("k")), rec, rebind)
	if err != nil {
		t.Fatalf("change record: %v", err)
	}
	if r, err := DecodeChangeRecord(got); err != nil || r.LeaseID != 0 || r.CreateRevision != 2 {
		t.Fatalf("change record rebound = %+v, %v; want an unrestored lease stripped", r, err)
	}

	unleased := EncodeMeta(&KeyMeta{CreateRevision: 1, ModRevision: 1, Version: 1})
	if got, err := RebindStoredLease(EncodeMetaKey([]byte("k")), unleased, rebind); err != nil || !bytes.Equal(got, unleased) {
		t.Fatalf("unleased meta = %x, %v; want it unchanged", got, err)
	}
	other := []byte("value")
	if got, err := RebindStoredLease([]byte("plain"), other, rebind); err != nil || !bytes.Equal(got, other) {
		t.Fatalf("other record = %q, %v; want it unchanged", got, err)
	}
	if _, err := RebindStoredLease(EncodeMetaKey([]byte("k")), []byte("short"), rebind); err == nil {
		t.Fatal("a malformed meta value was accepted")
	}
}
