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

package transport

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// VlogClient serves the verifiable logs of the transport's database, in the
// caller's own tenant: no request names a tenant. Its methods are named as
// the gRPC ones are, and carry the sdk/go/transport/vlogwire shapes REST, QUIC and
// MCP put on the wire, so every transport answers the same values.
type VlogClient interface {
	// VlogCreate creates a log, with a head-signing key when the request
	// names a key type.
	VlogCreate(ctx context.Context, req *vlogwire.CreateRequest) (*vlogwire.CreateResult, error)

	// VlogList lists the logs of the database.
	VlogList(ctx context.Context, req *vlogwire.ListRequest) (*vlogwire.ListResult, error)

	// VlogAppend appends entries to a log.
	VlogAppend(ctx context.Context, req *vlogwire.AppendRequest) (*vlogwire.AppendResult, error)

	// VlogGet reads a run of a log's entries.
	VlogGet(ctx context.Context, req *vlogwire.GetRequest) (*vlogwire.GetResult, error)

	// VlogProveInclusion returns the RFC 9162 proof that a leaf is in a tree
	// of the log.
	VlogProveInclusion(ctx context.Context, req *vlogwire.InclusionRequest) (*vlogwire.InclusionProof, error)

	// VlogProveConsistency returns the RFC 9162 proof that one tree of the
	// log is a prefix of another.
	VlogProveConsistency(ctx context.Context, req *vlogwire.ConsistencyRequest) (*vlogwire.ConsistencyProof, error)

	// VlogHead returns a log's current tree head and its latest checkpoint,
	// or its newest cosigned one, with the report on its cosignatures.
	VlogHead(ctx context.Context, req *vlogwire.HeadRequest) (*vlogwire.Head, error)

	// VlogSignHead signs a log's current head, answering its checkpoint as
	// a C2SP signed note.
	VlogSignHead(ctx context.Context, req *vlogwire.LogRequest) (*vlogwire.SignHeadResult, error)

	// VlogAddCosignatures stores the signature lines of a log's configured
	// cosigners with the checkpoint they cover, after the server verified
	// each. One line it refuses refuses them all.
	VlogAddCosignatures(ctx context.Context, req *vlogwire.AddCosignaturesRequest) (*vlogwire.AddCosignaturesResult, error)

	// VlogRotateKey rotates a log's head-signing key; a checkpoint signed
	// under an earlier key still verifies under it.
	VlogRotateKey(ctx context.Context, req *vlogwire.RotateKeyRequest) (*vlogwire.RotateKeyResult, error)

	// VlogExpireBodies removes the bodies of the entries before a cutoff, on
	// a log that allows it.
	VlogExpireBodies(ctx context.Context, req *vlogwire.ExpireRequest) (*vlogwire.ExpireResult, error)
}
