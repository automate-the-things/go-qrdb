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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The numeric index term golden fixture holds the term of each of
// goldenNumericValues, in order, each preceded by its length as a big-endian
// uint16. Index entries store these terms, so a release must keep reading
// and ordering every version it wrote.
const (
	numericFormat       = "numeric-index-term"
	numericVersionConst = "index.NumericEncodingVersion"
)

// goldenNumericValues are in ascending numeric order and cover both
// infinities, zero, both signs, fractions, exponents and an integer above
// 2^53.
var goldenNumericValues = []string{
	"-inf", "-1e300", "-9007199254740993", "-12345.678", "-1", "-0.001",
	"0", "0.001", "1", "3.14159", "12345.678", "9007199254740993", "1e300", "inf",
}

func goldenNumericTerms(t *testing.T) []byte {
	t.Helper()
	var out []byte
	for _, v := range goldenNumericValues {
		term, err := EncodeNumericValue(v)
		if err != nil {
			t.Fatalf("EncodeNumericValue(%q): %v", v, err)
		}
		out = binary.BigEndian.AppendUint16(out, uint16(len(term)))
		out = append(out, term...)
	}
	return out
}

func splitNumericFixture(data []byte) ([][]byte, error) {
	var terms [][]byte
	for len(data) > 0 {
		if len(data) < 2 {
			return nil, errors.New("truncated term length")
		}
		n := int(binary.BigEndian.Uint16(data))
		data = data[2:]
		if len(data) < n {
			return nil, errors.New("truncated term")
		}
		terms = append(terms, data[:n])
		data = data[n:]
	}
	return terms, nil
}

// TestNumericIndexTermGolden_Current guards the bytes numeric index terms are
// written with at NumericEncodingVersion.
func TestNumericIndexTermGolden_Current(t *testing.T) {
	formatgolden.Current(t, numericFormat, numericVersionConst, NumericEncodingVersion, "bin", goldenNumericTerms(t))
}

// TestNumericIndexTermGolden_Fixtures reads every checked-in numeric term
// fixture with current code: each term decodes to the value current code
// gives it, and the terms still sort in numeric order.
func TestNumericIndexTermGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, numericFormat) {
		terms, err := splitNumericFixture(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, numericFormat, numericVersionConst, f, err)
		}
		formatgolden.Field(t, numericFormat, numericVersionConst, f, "term count", len(terms), len(goldenNumericValues))
		for i, term := range terms {
			got, err := DecodeNumericValue(term)
			if err != nil {
				formatgolden.DecodeFailed(t, numericFormat, numericVersionConst, f, err)
			}
			want, err := EncodeNumericValue(goldenNumericValues[i])
			if err != nil {
				t.Fatalf("EncodeNumericValue(%q): %v", goldenNumericValues[i], err)
			}
			wantValue, err := DecodeNumericValue(want)
			if err != nil {
				t.Fatalf("DecodeNumericValue(%q): %v", goldenNumericValues[i], err)
			}
			formatgolden.Field(t, numericFormat, numericVersionConst, f, "value "+goldenNumericValues[i], got, wantValue)
			if i > 0 {
				formatgolden.Field(t, numericFormat, numericVersionConst, f,
					"order of "+goldenNumericValues[i-1]+" below "+goldenNumericValues[i], bytes.Compare(terms[i-1], term), -1)
			}
		}
	}
}
