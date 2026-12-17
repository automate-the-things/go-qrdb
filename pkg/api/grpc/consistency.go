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

package grpc

import (
	"context"

	"google.golang.org/grpc/metadata"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// readOptionsFromProto maps a proto ConsistencyLevel to consistency read
// options. The second return value is false when the level is UNSPECIFIED,
// signalling the handler to use its default (linearizable) read path so that
// clients omitting the field are unaffected.
func readOptionsFromProto(level pb.ConsistencyLevel) (consistency.ReadOptions, bool) {
	switch level {
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG:
		return consistency.ReadOptions{Consistency: consistency.Strong}, true
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_LINEARIZABLE:
		return consistency.ReadOptions{Consistency: consistency.Linearizable}, true
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL:
		return consistency.ReadOptions{Consistency: consistency.Eventual, AllowStale: true}, true
	default:
		return consistency.ReadOptions{}, false
	}
}

// consistencyMetadataKey is the incoming metadata key the SDK's gRPC and
// Unix-socket transports set to the requested read consistency. The proto
// enum has no follower-read value, so the SDK encodes a follower read as
// EVENTUAL in the body and names it here.
const consistencyMetadataKey = "x-qrdb-consistency"

// readOptionsFor maps a read request's consistency to read options. A
// follower read named by the x-qrdb-consistency metadata wins over the body's
// level (which the SDK sends as EVENTUAL for it); any other metadata value
// leaves the body's level in charge, as readOptionsFromProto maps it.
func readOptionsFor(ctx context.Context, level pb.ConsistencyLevel) (consistency.ReadOptions, bool) {
	// An explicit linearizable or strong read in the request itself wins:
	// metadata is inherited -- a caller's context, a forwarding hop -- and a
	// follower_read left in it must never downgrade a call that asked for a
	// leader-served read.
	if level == pb.ConsistencyLevel_CONSISTENCY_LEVEL_LINEARIZABLE ||
		level == pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG {
		return readOptionsFromProto(level)
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		follower, linearizable, strong := false, false, false
		for _, v := range md.Get(consistencyMetadataKey) {
			switch l, err := consistency.ParseLevel(v); {
			case err != nil:
			case l == consistency.FollowerRead:
				follower = true
			case l == consistency.Linearizable:
				linearizable = true
			case l == consistency.Strong:
				strong = true
			}
		}
		// Metadata values accumulate as a context is passed on, so an
		// inherited follower_read can sit beside the call's own linearizable
		// or strong; the leader-served level wins whichever order they
		// arrived in, linearizable over strong.
		if follower && linearizable {
			return consistency.ReadOptions{Consistency: consistency.Linearizable}, true
		}
		if follower && strong {
			return consistency.ReadOptions{Consistency: consistency.Strong}, true
		}
		if follower {
			return consistency.ReadOptions{Consistency: consistency.FollowerRead}, true
		}
	}
	return readOptionsFromProto(level)
}

// vectorConsistencyFromProto maps a proto ConsistencyLevel to the vector
// service's ConsistencyLevel. UNSPECIFIED maps to ConsistencyStrong, which
// is the zero value and preserves the behavior of clients that formerly sent
// an int32 field value of 0.
//
// Proto enum → service mapping:
//
//	UNSPECIFIED (0) → ConsistencyStrong (0)   // backward-compat default
//	STRONG      (1) → ConsistencyStrong (0)
//	LINEARIZABLE(2) → ConsistencyLinearizable (1)
//	EVENTUAL    (3) → ConsistencyEventual (2)
func vectorConsistencyFromProto(level pb.ConsistencyLevel) service.ConsistencyLevel {
	switch level {
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_LINEARIZABLE:
		return service.ConsistencyLinearizable
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL:
		return service.ConsistencyEventual
	default:
		// UNSPECIFIED and STRONG both map to ConsistencyStrong.
		return service.ConsistencyStrong
	}
}

// writeModeFromProto maps a proto WriteMode to a writemode.Mode. The second
// return value is false when the mode is UNSPECIFIED, signalling the handler
// to use its default (sync/quorum) write path.
func writeModeFromProto(mode pb.WriteMode) (writemode.Mode, bool) {
	switch mode {
	case pb.WriteMode_WRITE_MODE_SYNC:
		return writemode.Sync, true
	case pb.WriteMode_WRITE_MODE_WAL_DURABLE:
		return writemode.WALDurable, true
	case pb.WriteMode_WRITE_MODE_BATCHED:
		return writemode.Batched, true
	default:
		return writemode.Sync, false
	}
}
