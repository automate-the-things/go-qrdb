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

package protocol

import (
	"encoding/binary"
	"errors"
	"testing"
)

// encodePreMergeVectorUpdateMetadata transcribes the OpVectorUpdateMetadata
// encoder from before the merge layout (main before #923): the metadata
// block follows the timestamp directly, with no flags byte and no
// delete-key block. A binary of that release writes this layout whatever
// the feature gate says, because it has no gate.
func encodePreMergeVectorUpdateMetadata(t *testing.T, name string, id uint64, ts int64, metadata map[string]string) []byte {
	t.Helper()
	nameSize, err := vectorNameSize(name)
	if err != nil {
		t.Fatalf("vectorNameSize: %v", err)
	}
	metaSize, err := ParamBlockSize(metadata)
	if err != nil {
		t.Fatalf("ParamBlockSize: %v", err)
	}
	size, err := addSizes(headerSize, nameSize, 8, 8, metaSize)
	if err != nil {
		t.Fatalf("addSizes: %v", err)
	}
	buf := make([]byte, size)
	buf[0] = OpVectorUpdateMetadata
	off, err := writeVectorName(buf, 1, name)
	if err != nil {
		t.Fatalf("writeVectorName: %v", err)
	}
	binary.LittleEndian.PutUint64(buf[off:], id)
	off += 8
	binary.LittleEndian.PutUint64(buf[off:], uint64(ts))
	off += 8
	if _, err := WriteParamBlock(buf, off, metadata); err != nil {
		t.Fatalf("WriteParamBlock: %v", err)
	}
	return buf
}

// TestDecodeVectorUpdateMetadata_PreMergeLayoutIsRefused pins what this
// binary does with an OpVectorUpdateMetadata entry written in the layout
// from before the merge flag (r2b P1 on #1771): the decoder refuses it with
// *InvalidCommandError, the same way for the same bytes, and never applies
// it as some other update. Decoding the old layout instead is an open owner
// question (ruling 1354 bans compatibility code; the planned
// rolling-upgrades SPEC row asks for no decode failure across adjacent
// releases), so this test changes with that answer.
func TestDecodeVectorUpdateMetadata_PreMergeLayoutIsRefused(t *testing.T) {
	cases := map[string]map[string]string{
		"no metadata": nil,
		"one key":     {"k": "v"},
		"three keys":  {"a": "1", "b": "2", "c": "3"},
		"long key":    {"category-with-a-long-name": "a value"},
	}
	for name, metadata := range cases {
		t.Run(name, func(t *testing.T) {
			cmd := encodePreMergeVectorUpdateMetadata(t, "ns", 7, 42, metadata)
			for range 2 {
				got, err := DecodeVectorUpdateMetadata(cmd[1:])
				var invalid *InvalidCommandError
				if !errors.As(err, &invalid) {
					t.Fatalf("decoding a pre-merge entry = %+v, %v; want *InvalidCommandError", got, err)
				}
			}
		})
	}
}
