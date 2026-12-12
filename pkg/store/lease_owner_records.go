package store

import (
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// RenameStoredLeaseOwner returns a stored record of a lease ownership
// record (service.LeaseOwnerKeyPrefix) under the name its lease's new id
// gives it: the record's key names the lease id, which a restore changes.
// owner reports whether the record is an ownership record at all; live is
// false for one whose lease the restore does not bring (an earlier
// revision of a revoked lease's record), which the restore leaves out,
// since under its old name it could overwrite a record of the target's own
// lease of that id. It renames the record's data, meta and revision-index
// keys alike.
func RenameStoredLeaseOwner(stored []byte, rebind func(old int64) int64) (renamed []byte, owner, live bool, err error) {
	key, sel := mvcc.StoredSelectionKey(stored)
	if !sel {
		return nil, false, false, nil
	}
	ns, old, ok := service.LeaseOwnerID(key)
	if !ok {
		return nil, false, false, nil
	}
	nid := rebind(old)
	if nid == 0 {
		return nil, true, false, nil
	}
	name := service.LeaseOwnerKey(ns, nid)
	switch stored[0] {
	case mvcc.EncodeMetaKey(nil)[0]:
		return mvcc.EncodeMetaKey(name), true, true, nil
	case mvcc.EncodeDataKey(nil, 0)[0]:
		_, rev, err := mvcc.DecodeDataKey(stored)
		if err != nil {
			return nil, true, false, err
		}
		return mvcc.EncodeDataKey(name, rev), true, true, nil
	case mvcc.EncodeRevIndexKey(0, nil)[0]:
		rev, _, err := mvcc.DecodeRevIndexKey(stored)
		if err != nil {
			return nil, true, false, err
		}
		return mvcc.EncodeRevIndexKey(rev, name), true, true, nil
	}
	return nil, true, false, fmt.Errorf("lease ownership record %q has an unknown stored kind", key)
}
