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

package index

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The text index entry golden fixture holds the stored form
// (EncodeTextValue) of each of goldenTextValues, in order, each preceded by
// its length as a big-endian uint16. Index entries store these terms, so a
// release must keep reading and ordering every version it wrote.
const (
	textFormat       = "text-index-term"
	textVersionConst = "index.TextEncodingVersion"
)

// goldenTextValues are in ascending byte order and cover the empty value,
// zero bytes, a value and its extensions by a byte below ':' and by ':'
// itself, and a 0xFF byte.
var goldenTextValues = []string{
	"", "\x00", "\x00\x00", "a", "a\x00", "a\x00b", "a/x", "a1", "a:", "a:b", "b", "\xff",
}

func goldenTextTerms() []byte {
	var out []byte
	for _, v := range goldenTextValues {
		term := EncodeTextValue([]byte(v))
		out = binary.BigEndian.AppendUint16(out, uint16(len(term)))
		out = append(out, term...)
	}
	return out
}

// TestTextIndexTermGolden_Current guards the bytes text index entries are
// written with at TextEncodingVersion.
func TestTextIndexTermGolden_Current(t *testing.T) {
	formatgolden.Current(t, textFormat, textVersionConst, TextEncodingVersion, "bin", goldenTextTerms())
}

// TestTextIndexTermGolden_Fixtures reads every checked-in text term fixture
// with current code: each term decodes to its value, current code writes the
// same term, and the terms still sort in value order.
func TestTextIndexTermGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, textFormat) {
		terms, err := splitNumericFixture(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, textFormat, textVersionConst, f, err)
		}
		formatgolden.Field(t, textFormat, textVersionConst, f, "term count", len(terms), len(goldenTextValues))
		for i, term := range terms {
			name := strconv.Quote(goldenTextValues[i])
			formatgolden.Field(t, textFormat, textVersionConst, f, "value "+name, string(DecodeTextValue(term)), goldenTextValues[i])
			formatgolden.Field(t, textFormat, textVersionConst, f, "term of "+name, string(term), string(EncodeTextValue([]byte(goldenTextValues[i]))))
			if i > 0 {
				formatgolden.Field(t, textFormat, textVersionConst, f,
					"order of "+strconv.Quote(goldenTextValues[i-1])+" below "+name, bytes.Compare(terms[i-1], term), -1)
			}
		}
	}
}
