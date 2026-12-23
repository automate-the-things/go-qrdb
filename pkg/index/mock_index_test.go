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

// deletefailIndex is an Index whose Delete always returns deleteErr.
type deletefailIndex struct {
	deleteErr error
}

func (f *deletefailIndex) Put(_ []byte, _ []byte) error                  { return nil }
func (f *deletefailIndex) Get(_ []byte) ([][]byte, error)                { return nil, nil }
func (f *deletefailIndex) Delete(_ []byte, _ []byte) error               { return f.deleteErr }
func (f *deletefailIndex) Scan(_, _ []byte) (map[string][][]byte, error) { return nil, nil }
func (f *deletefailIndex) GetAll() ([][]byte, error)                     { return nil, nil }
func (f *deletefailIndex) Clear() error                                  { return nil }
func (f *deletefailIndex) Close() error                                  { return nil }

// putfailIndex is an Index whose Put always returns putErr.
// Delete succeeds so the old-value removal succeeds; Put then fails for the new value.
type putfailIndex struct {
	putErr error
}

func (f *putfailIndex) Put(_ []byte, _ []byte) error                  { return f.putErr }
func (f *putfailIndex) Get(_ []byte) ([][]byte, error)                { return nil, nil }
func (f *putfailIndex) Delete(_ []byte, _ []byte) error               { return nil }
func (f *putfailIndex) Scan(_, _ []byte) (map[string][][]byte, error) { return nil, nil }
func (f *putfailIndex) GetAll() ([][]byte, error)                     { return nil, nil }
func (f *putfailIndex) Clear() error                                  { return nil }
func (f *putfailIndex) Close() error                                  { return nil }
