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

package sqlitevfs

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	sqliteMetaFormat       = "sqlitevfs-meta"
	sqliteMetaVersionConst = "sqlitevfs.FormatVersion"
)

func goldenSQLiteMeta() Meta {
	return Meta{
		FormatVersion: FormatVersion,
		PageSize:      4096,
		PageCount:     17,
		Generation:    3,
		ChangeCounter: 0x0102030405060708,
	}
}

// TestSQLiteMetaGolden_Current guards the bytes of the SQLite page-store meta
// record at FormatVersion.
func TestSQLiteMetaGolden_Current(t *testing.T) {
	got, err := goldenSQLiteMeta().MarshalBinary()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	formatgolden.Current(t, sqliteMetaFormat, sqliteMetaVersionConst, uint64(FormatVersion), "bin", got)
}

// TestSQLiteMetaGolden_Fixtures reads every checked-in meta fixture with
// current code.
func TestSQLiteMetaGolden_Fixtures(t *testing.T) {
	want := goldenSQLiteMeta()
	for _, f := range formatgolden.Fixtures(t, sqliteMetaFormat) {
		var m Meta
		if err := m.UnmarshalBinary(f.Data); err != nil {
			formatgolden.DecodeFailed(t, sqliteMetaFormat, sqliteMetaVersionConst, f, err)
		}
		formatgolden.Field(t, sqliteMetaFormat, sqliteMetaVersionConst, f, "FormatVersion", m.FormatVersion, f.Version)
		formatgolden.Field(t, sqliteMetaFormat, sqliteMetaVersionConst, f, "PageSize", m.PageSize, want.PageSize)
		formatgolden.Field(t, sqliteMetaFormat, sqliteMetaVersionConst, f, "PageCount", m.PageCount, want.PageCount)
		formatgolden.Field(t, sqliteMetaFormat, sqliteMetaVersionConst, f, "Generation", m.Generation, want.Generation)
		formatgolden.Field(t, sqliteMetaFormat, sqliteMetaVersionConst, f, "ChangeCounter", m.ChangeCounter, want.ChangeCounter)
	}
}
