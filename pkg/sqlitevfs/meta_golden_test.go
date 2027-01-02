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
