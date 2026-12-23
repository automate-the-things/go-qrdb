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

package encfs

import (
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	encfsHeaderFormat       = "encfs-header"
	encfsHeaderVersionConst = "encfs.headerVersion"
)

// identityKEK stands in for the barrier: the golden fixture guards the
// header's own layout, so the wrapped DEK is the wrap plaintext itself and
// the fixture does not depend on barrier randomness.
type identityKEK struct{}

func (identityKEK) Encrypt(p []byte) ([]byte, error) { return append([]byte(nil), p...), nil }
func (identityKEK) Decrypt(c []byte) ([]byte, error) { return append([]byte(nil), c...), nil }

func goldenEncfsHeader() *header {
	h := &header{Version: headerVersion, Flags: headerFlagFramed, BlockSize: BlockSize}
	for i := range h.DEK {
		h.DEK[i] = byte(i + 1)
	}
	h.WrappedDEK = wrappedDEKPlaintext(h.DEK[:], h.Flags)
	return h
}

// TestEncfsHeaderGolden_Current guards the bytes of an encrypted file's
// header at headerVersion.
func TestEncfsHeaderGolden_Current(t *testing.T) {
	formatgolden.Current(t, encfsHeaderFormat, encfsHeaderVersionConst, uint64(headerVersion), "bin", goldenEncfsHeader().marshal())
}

// TestEncfsHeaderGolden_Fixtures reads every checked-in header fixture with
// current code.
func TestEncfsHeaderGolden_Fixtures(t *testing.T) {
	want := goldenEncfsHeader()
	for _, f := range formatgolden.Fixtures(t, encfsHeaderFormat) {
		h, err := readHeader(bytes.NewReader(f.Data), identityKEK{})
		if err != nil {
			formatgolden.DecodeFailed(t, encfsHeaderFormat, encfsHeaderVersionConst, f, err)
		}
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "Version", h.Version, f.Version)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "Flags", h.Flags, want.Flags)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "BlockSize", h.BlockSize, want.BlockSize)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "DEK", h.DEK, want.DEK)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "totalSize", h.totalSize(), len(f.Data))
	}
}
