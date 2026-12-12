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
