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

//go:build qrdb_sql

package catalog

import (
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	sqlRowFormat       = "sql-row"
	sqlRowVersionConst = "catalog.rowFormatVersion"
)

func goldenRowTable() *service.TableDef {
	return &service.TableDef{
		Name:          "orders",
		SchemaVersion: 3,
		Columns: []service.ColumnDef{
			{Name: "id", Type: "BIGINT UNSIGNED"},
			{Name: "name", Type: "VARCHAR(100)"},
			{Name: "nick", Type: "VARCHAR(100)", Nullable: true},
			{Name: "qty", Type: "INT"},
			{Name: "price", Type: "DOUBLE"},
			{Name: "blob", Type: "VARBINARY(16)"},
		},
		PrimaryKey: []service.PKColumn{{Name: "id"}},
	}
}

func goldenRow() sqle.Row {
	return sqle.Row{uint64(42), "alice", nil, int32(-7), float64(12.5), []byte{0xde, 0xad, 0xbe, 0xef}}
}

func goldenRowCodec(t *testing.T) *RowCodec {
	t.Helper()
	rc, err := NewRowCodec(goldenRowTable())
	if err != nil {
		t.Fatalf("NewRowCodec: %v", err)
	}
	return rc
}

// TestSQLRowGolden_Current guards the bytes of a relational row at
// rowFormatVersion.
func TestSQLRowGolden_Current(t *testing.T) {
	got, err := goldenRowCodec(t).Encode(goldenRow())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	formatgolden.Current(t, sqlRowFormat, sqlRowVersionConst, uint64(rowFormatVersion), "bin", got)
}

// TestSQLRowGolden_Fixtures reads every checked-in row fixture with the codec
// of the table layout that holds that format version, and checks that the
// codec of the other layout refuses it.
func TestSQLRowGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, sqlRowFormat) {
		def, other := goldenRowTable(), goldenRowTable()
		def.Layout, other.Layout = service.TableLayoutCurrent, service.TableLayoutNanoseconds
		if f.Data[2] == rowFormatVersionNanoseconds {
			def, other = other, def
		}
		rc, err := NewRowCodec(def)
		if err != nil {
			t.Fatalf("NewRowCodec: %v", err)
		}
		otherCodec, err := NewRowCodec(other)
		if err != nil {
			t.Fatalf("NewRowCodec: %v", err)
		}
		var refused *UnsupportedRowFormatError
		if _, err := otherCodec.Decode(f.Data); !errors.As(err, &refused) {
			t.Fatalf("golden fixture %s: codec of layout %d returned %v, want *UnsupportedRowFormatError", f.Path, other.Layout, err)
		}
		row, err := rc.Decode(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, sqlRowFormat, sqlRowVersionConst, f, err)
		}
		formatgolden.Field(t, sqlRowFormat, sqlRowVersionConst, f, "format version byte", f.Data[2], f.Version)
		formatgolden.Field(t, sqlRowFormat, sqlRowVersionConst, f, "schemaVersion", binary.LittleEndian.Uint32(f.Data[3:7]), goldenRowTable().SchemaVersion)
		if !reflect.DeepEqual(row, goldenRow()) {
			formatgolden.Field(t, sqlRowFormat, sqlRowVersionConst, f, "row", row, goldenRow())
			t.Fatalf("golden fixture %s: decoded row %#v, want %#v", f.Path, row, goldenRow())
		}
		ok, err := RowSchemaVersionAtLeast(def, f.Data, goldenRowTable().SchemaVersion)
		if err != nil || !ok {
			formatgolden.DecodeFailed(t, sqlRowFormat, sqlRowVersionConst, f, err)
		}
	}
}
