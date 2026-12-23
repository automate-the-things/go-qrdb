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

package engine

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

func TestCheckpointBody_RoundTrips(t *testing.T) {
	params := map[string]string{"m": "16", "ef": "200"}
	body, err := encodeCheckpointBody(42, vector.IndexHNSW, params, 7, []byte("payload-bytes"))
	if err != nil {
		t.Fatalf("encodeCheckpointBody: %v", err)
	}
	hdr, err := decodeCheckpointBody(body)
	if err != nil {
		t.Fatalf("decodeCheckpointBody: %v", err)
	}
	if hdr.version != checkpointFormatVersion {
		t.Fatalf("version = %d, want %d", hdr.version, checkpointFormatVersion)
	}
	if hdr.seq != 42 {
		t.Fatalf("seq = %d, want 42", hdr.seq)
	}
	if hdr.indexType != vector.IndexHNSW {
		t.Fatalf("indexType = %d, want %d", hdr.indexType, vector.IndexHNSW)
	}
	if hdr.generation != 7 {
		t.Fatalf("generation = %d, want 7", hdr.generation)
	}
	if hdr.params["m"] != "16" || hdr.params["ef"] != "200" {
		t.Fatalf("params = %v, want %v", hdr.params, params)
	}
	if string(hdr.payload) != "payload-bytes" {
		t.Fatalf("payload = %q, want %q", hdr.payload, "payload-bytes")
	}
}

func TestDecodeCheckpointBody_TooShortIsRefused(t *testing.T) {
	if _, err := decodeCheckpointBody(make([]byte, 5)); err == nil {
		t.Fatal("decodeCheckpointBody(too short) = nil error, want one")
	}
}

func TestDecodeCheckpointBody_TruncatedParamBlockIsRefused(t *testing.T) {
	// A valid 18-byte header with no param block bytes following it: long
	// enough to pass the length floor, too short for ReadParamBlock.
	data := make([]byte, 18)
	if _, err := decodeCheckpointBody(data); err == nil {
		t.Fatal("decodeCheckpointBody(truncated param block) = nil error, want one")
	}
}
