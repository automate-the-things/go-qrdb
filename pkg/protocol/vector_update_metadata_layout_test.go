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
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

// encodePreMergeVectorUpdateMetadata transcribes the OpVectorUpdateMetadata
// encoder of main before #923: the metadata block follows the timestamp
// directly. Opcode 76 keeps that layout; a merge is OpVectorMergeMetadata.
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

// TestDecodeVectorUpdateMetadata_PreMergeLayoutDecodesAsBefore pins that an
// OpVectorUpdateMetadata entry a binary of main before #923 wrote decodes to
// the same replace it did there, and that a replace still writes those bytes.
func TestDecodeVectorUpdateMetadata_PreMergeLayoutDecodesAsBefore(t *testing.T) {
	cases := map[string]map[string]string{
		"no metadata": nil,
		"one key":     {"k": "v"},
		"three keys":  {"a": "1", "b": "2", "c": "3"},
		"long key":    {"category-with-a-long-name": "a value"},
	}
	for name, metadata := range cases {
		t.Run(name, func(t *testing.T) {
			cmd := encodePreMergeVectorUpdateMetadata(t, "ns", 7, 42, metadata)
			want := VectorUpdateMetadataParams{Name: "ns", ID: 7, TimestampUnixNano: 42, Metadata: metadata}
			for range 2 {
				got, err := DecodeVectorUpdateMetadata(cmd[1:])
				if err != nil {
					t.Fatalf("decoding a pre-merge entry: %v", err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("decoded %+v, want %+v", got, want)
				}
			}
			// A replace is still written in that layout, byte for byte.
			enc, err := EncodeVectorUpdateMetadata(want)
			if err != nil {
				t.Fatalf("EncodeVectorUpdateMetadata: %v", err)
			}
			if !bytes.Equal(enc, cmd) {
				t.Fatalf("replace encodes % x, want the pre-merge layout % x", enc, cmd)
			}
		})
	}
}

func TestDecodeVectorMergeMetadata_TruncatedDeleteBlockIsRefused(t *testing.T) {
	cmd, err := EncodeVectorUpdateMetadata(VectorUpdateMetadataParams{
		Name: "ns", ID: 1, Merge: true, Metadata: map[string]string{"a": "1"}, DeleteKeys: []string{"b"},
	})
	if err != nil {
		t.Fatalf("EncodeVectorUpdateMetadata: %v", err)
	}
	for n := 1; n < len(cmd)-1; n++ {
		var invalid *InvalidCommandError
		if _, err := DecodeVectorMergeMetadata(cmd[1:n]); !errors.As(err, &invalid) {
			t.Fatalf("DecodeVectorMergeMetadata of %d bytes = %v, want *InvalidCommandError", n-1, err)
		}
	}
}

func TestVectorIndexPatch_RoundTripsOnItsOwnOpcode(t *testing.T) {
	want := VectorIndexReconfigureParams{Name: "ns", IndexType: 1, IndexParams: map[string]string{"m": "16"}, Patch: true}
	cmd, err := EncodeVectorIndexReconfigure(want)
	if err != nil {
		t.Fatalf("EncodeVectorIndexReconfigure: %v", err)
	}
	if cmd[0] != OpVectorIndexPatch {
		t.Fatalf("opcode = %d, want OpVectorIndexPatch %d", cmd[0], OpVectorIndexPatch)
	}
	got, err := DecodeVectorIndexPatch(cmd[1:])
	if err != nil {
		t.Fatalf("DecodeVectorIndexPatch: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded %+v, want %+v", got, want)
	}
	replace := want
	replace.Patch = false
	rcmd, err := EncodeVectorIndexReconfigure(replace)
	if err != nil {
		t.Fatalf("EncodeVectorIndexReconfigure: %v", err)
	}
	if rcmd[0] != OpVectorIndexReconfigure || !bytes.Equal(rcmd[1:], cmd[1:]) {
		t.Fatalf("replace encodes % x, want opcode 77 and the patch payload", rcmd)
	}
}
