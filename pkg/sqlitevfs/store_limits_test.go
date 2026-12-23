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

package sqlitevfs

import (
	"encoding/base64"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
)

// TestDefaultStageChunkFitsEveryTransportRequest asserts a default staging
// commit, its page bytes base64 encoded as the JSON codec sends them plus a
// key and framing allowance per page of the smallest SQLite page size, fits
// the default request limit of every transport.
func TestDefaultStageChunkFitsEveryTransportRequest(t *testing.T) {
	const minPageSize, perPageFraming = 512, 256
	request := base64.StdEncoding.EncodedLen(DefaultStageChunkBytes) + DefaultStageChunkBytes/minPageSize*perPageFraming
	for name, limit := range map[string]int{
		"grpc": grpc.DefaultMaxMessageBytes,
		"rest": rest.DefaultMaxBodyBytes,
		"quic": quic.DefaultMaxPayloadBytes,
	} {
		if request > limit {
			t.Errorf("default staging commit of %d bytes exceeds the %s request limit of %d", request, name, limit)
		}
	}
}

// TestTransportRequestBytesFitsEveryTransport pins the literal request cap to
// the transports' defaults: store.go does not import the network APIs (the
// lean standalone graph forbids it), so a transport default that shrinks
// below the cap fails here.
func TestTransportRequestBytesFitsEveryTransport(t *testing.T) {
	limits := map[string]int{
		"grpc": grpc.DefaultMaxMessageBytes,
		"rest": rest.DefaultMaxBodyBytes,
		"quic": quic.DefaultMaxPayloadBytes,
	}
	for name, limit := range limits {
		if TransportRequestBytes > limit {
			t.Errorf("TransportRequestBytes %d exceeds the %s default request limit %d", TransportRequestBytes, name, limit)
		}
	}
	if want := min(limits["grpc"], limits["rest"], limits["quic"]); TransportRequestBytes != want {
		t.Errorf("TransportRequestBytes = %d, want the smallest transport default %d", TransportRequestBytes, want)
	}
}
