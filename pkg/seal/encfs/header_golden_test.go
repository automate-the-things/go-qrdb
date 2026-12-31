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
	"errors"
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

func goldenEncfsHeader(t *testing.T) *header {
	t.Helper()
	h := &header{Version: headerVersion, Flags: headerFlagFramed, BlockSize: BlockSize, Algorithms: defaultAlgorithms(t)}
	for i := range h.DEK {
		h.DEK[i] = byte(i + 1)
	}
	h.WrappedDEK = wrappedDEKPlaintext(h.DEK[:], h.Flags, h.Algorithms.stored)
	return h
}

// TestEncfsHeaderGolden_Current guards the bytes of an encrypted file's
// header at headerVersion.
func TestEncfsHeaderGolden_Current(t *testing.T) {
	formatgolden.Current(t, encfsHeaderFormat, encfsHeaderVersionConst, uint64(headerVersion), "bin", goldenEncfsHeader(t).marshal())
}

// TestEncfsHeaderGolden_Fixtures reads every checked-in header fixture with
// current code. A version before the algorithm header names no algorithm: its
// fixture stays to show that it is refused.
func TestEncfsHeaderGolden_Fixtures(t *testing.T) {
	want := goldenEncfsHeader(t)
	for _, f := range formatgolden.Fixtures(t, encfsHeaderFormat) {
		h, err := readHeader(bytes.NewReader(f.Data), identityKEK{})
		if f.Version < headerVersion {
			if !errors.Is(err, ErrUnsupportedVersion) {
				t.Errorf("%s version %d: %v, want ErrUnsupportedVersion", encfsHeaderFormat, f.Version, err)
			}
			continue
		}
		if err != nil {
			formatgolden.DecodeFailed(t, encfsHeaderFormat, encfsHeaderVersionConst, f, err)
		}
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "Version", h.Version, f.Version)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "Flags", h.Flags, want.Flags)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "BlockSize", h.BlockSize, want.BlockSize)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "DEK", h.DEK, want.DEK)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "Algorithms", h.Algorithms.Header, want.Algorithms.Header)
		formatgolden.Field(t, encfsHeaderFormat, encfsHeaderVersionConst, f, "totalSize", h.totalSize(), len(f.Data))
	}
}
