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
