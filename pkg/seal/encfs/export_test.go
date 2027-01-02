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
	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
)

// NewSelecting is New for an FS that writes new files with algorithms.
func NewSelecting(base filesys.FS, barrier barrierKEK, algorithms algparams.Selection) filesys.FS {
	return &FS{base: base, barrier: barrier, algorithms: algorithms}
}

// StoredAlgorithms returns the algorithms the header of a file names, given
// the file's bytes. It authenticates nothing.
func StoredAlgorithms(raw []byte) (algparams.Header, error) {
	if len(raw) < fixedHeaderSize || string(raw[:lenMagic]) != headerMagic {
		return algparams.Header{}, ErrInvalidHeader
	}
	h, err := readAlgorithmHeader(raw[offReserved : offReserved+lenReserved])
	return h.Header, err
}
