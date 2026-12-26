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

package rowlock

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The row-lock record golden fixture is the record's key, one NUL byte, and
// its value, as the current encoder writes them (keys never hold a NUL).
const (
	rowlockFormat       = "rowlock-record"
	rowlockVersionConst = "rowlock.recordVersion"
	goldenLockKey       = "orders/42"
	goldenLockOwner     = "0123456789abcdef0123456789abcdef"
	goldenLockEnqueued  = int64(1767225600123456789)
)

func goldenRowlockRecord() []byte {
	key := recordKey(goldenLockKey, goldenLockOwner, ModeExclusive)
	return append(append([]byte(key), 0), encodeValue(ModeExclusive, goldenLockEnqueued)...)
}

func splitRowlockFixture(data []byte) (*kv.KeyValue, error) {
	i := bytes.IndexByte(data, 0)
	if i < 0 {
		return nil, errors.New("fixture has no NUL between key and value")
	}
	return &kv.KeyValue{Key: data[:i], Value: data[i+1:], CreateRevision: 7}, nil
}

// TestRowlockRecordGolden_Current guards the bytes a row-lock record is
// written with at recordVersion.
func TestRowlockRecordGolden_Current(t *testing.T) {
	formatgolden.Current(t, rowlockFormat, rowlockVersionConst, recordVersion, "bin", goldenRowlockRecord())
}

// TestRowlockRecordGolden_Fixtures reads every checked-in row-lock record
// fixture with current code.
func TestRowlockRecordGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, rowlockFormat) {
		kvp, err := splitRowlockFixture(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, rowlockFormat, rowlockVersionConst, f, err)
		}
		rec, err := parseRecord(kvp)
		if err != nil {
			formatgolden.DecodeFailed(t, rowlockFormat, rowlockVersionConst, f, err)
		}
		formatgolden.Field(t, rowlockFormat, rowlockVersionConst, f, "version byte", kvp.Value[0], f.Version)
		formatgolden.Field(t, rowlockFormat, rowlockVersionConst, f, "key", rec.key, goldenLockKey)
		formatgolden.Field(t, rowlockFormat, rowlockVersionConst, f, "owner", rec.owner, goldenLockOwner)
		formatgolden.Field(t, rowlockFormat, rowlockVersionConst, f, "mode", rec.mode, ModeExclusive)
		formatgolden.Field(t, rowlockFormat, rowlockVersionConst, f, "enqueued", int64(binary.BigEndian.Uint64(kvp.Value[2:])), goldenLockEnqueued)
	}
}
