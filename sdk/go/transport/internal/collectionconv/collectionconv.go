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

// Package collectionconv converts between the transport collection types and
// the protobuf messages. It is shared by the gRPC, Unix (gRPC-over-UDS) and
// QUIC transports, which exchange the SAME protobuf messages, so the
// conversion lives in exactly one place instead of being duplicated per
// transport. It is internal: only the transport implementations may import it.
package collectionconv

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ToCreateRequest converts a transport create request into its protobuf
// message, index definitions and storage codec included.
func ToCreateRequest(req transport.CreateCollectionRequest) *pb.CreateCollectionRequest {
	out := &pb.CreateCollectionRequest{
		Database:     req.Database,
		Name:         req.Name,
		IdStrategy:   req.IDStrategy,
		FieldHash:    req.FieldHash,
		StorageCodec: req.StorageCodec,
	}
	for _, d := range req.Indexes {
		out.Indexes = append(out.Indexes, &pb.CollectionIndexDefinition{FieldName: d.FieldName, Unique: d.Unique, Sparse: d.Sparse})
	}
	return out
}

// ToCollectionInfo converts a protobuf CollectionInfoResponse into a
// transport.CollectionInfo, with its index definitions and lifecycle state.
func ToCollectionInfo(p *pb.CollectionInfoResponse) *transport.CollectionInfo {
	info := &transport.CollectionInfo{
		Name:          p.GetName(),
		Database:      p.GetDatabase(),
		IDStrategy:    p.GetIdStrategy(),
		FieldHash:     p.GetFieldHash(),
		Schema:        p.GetSchema(),
		DocumentCount: p.GetDocumentCount(),
		StorageCodec:  p.GetStorageCodec(),
		CreatedAt:     p.GetCreatedAt(),
		State:         p.GetState(),
		StateSince:    p.GetStateSince(),
	}
	for _, d := range p.GetIndexes() {
		info.Indexes = append(info.Indexes, transport.CollectionIndexDefinition{
			FieldName: d.GetFieldName(), Unique: d.GetUnique(), Sparse: d.GetSparse(),
		})
	}
	return info
}
