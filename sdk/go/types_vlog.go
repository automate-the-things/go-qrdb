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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/vlog"

// ---------------------------------------------------------------------------
// Verifiable-log head-signing seam
//
// Every verifiable log signs its heads with a key a HeadSignerProvider
// creates and signs with. go-qrdb ships only the software provider, which
// keeps the key as the log's own sealed k/<version> record; an embedder that
// keeps its keys in hardware or a remote KMS implements HeadSignerProvider
// and passes it to node.WithHeadSignerProvider or, embedding the server
// directly, sdk/go/server.WithHeadSignerProvider. (Aliases pkg/vlog.)
// ---------------------------------------------------------------------------

// HeadSignerProvider creates a log's head-signing key and returns the signer
// for one of its versions. (Aliases pkg/vlog.HeadSignerProvider.)
type HeadSignerProvider = vlog.HeadSignerProvider

// HeadSigner signs one log's checkpoints with one key version. (Aliases
// pkg/vlog.HeadSigner.)
type HeadSigner = vlog.HeadSigner

// HeadSignerCreateKeyRequest names the log and the key a provider creates.
// (Aliases pkg/vlog.CreateKeyRequest.)
type HeadSignerCreateKeyRequest = vlog.CreateKeyRequest

// HeadSignerCreatedKey is what a provider returns for a created key: its
// reference, its public key and, from the software provider only, the sealed
// record the log stores. (Aliases pkg/vlog.CreatedKey.)
type HeadSignerCreatedKey = vlog.CreatedKey

// HeadSignerRequest names the log and the key version a signer is asked
// for. (Aliases pkg/vlog.HeadSignerRequest.)
type HeadSignerRequest = vlog.HeadSignerRequest

// HeadKey is one version of a log's head-signing key as its descriptor
// records it. (Aliases pkg/vlog.HeadKey.)
type HeadKey = vlog.HeadKey

// VlogCosignerKey is one cosigner key a log is created with, in
// vlogwire.CreateRequest.Cosigners: its name, its type, the party that holds
// it and the public key. (Aliases pkg/vlog.CosignerKey.)
type VlogCosignerKey = vlog.CosignerKey

// VlogWatch is one watched log as a node reports it. (Aliases pkg/vlog.Watch.)
type VlogWatch = vlog.Watch

// VlogWatchCosigner is one cosigner key a node holds for a watched log, in
// vlogwire.WatchCreateRequest.Cosigners. (Aliases pkg/vlog.WatchCosigner.)
type VlogWatchCosigner = vlog.WatchCosigner

// VlogInvalidDescriptorError reports a log descriptor the service refuses. (Aliases pkg/vlog.InvalidDescriptorError.)
type VlogInvalidDescriptorError = vlog.InvalidDescriptorError

// VlogLogID names one log: its tenant, its database and its name in that
// database. (Aliases pkg/vlog.LogID.)
type VlogLogID = vlog.LogID

// VlogLogExistsError reports the creation of a log that already exists.
// (Aliases pkg/vlog.LogExistsError.)
type VlogLogExistsError = vlog.LogExistsError

// VlogLogNotFoundError reports an operation on a log that was never created.
// (Aliases pkg/vlog.LogNotFoundError.)
type VlogLogNotFoundError = vlog.LogNotFoundError

// VlogSignedHead is a log's tree head with its signature and the version of
// the head-signing key that made it. (Aliases pkg/vlog.SignedHead.)
type VlogSignedHead = vlog.SignedHead

// VlogVerifyHead checks a signed head of the log with the given origin
// against a public key. (Aliases pkg/vlog.VerifyHead.)
var VlogVerifyHead = vlog.VerifyHead

// HeadSignatureType names a head-signing key's algorithm. (Aliases
// pkg/vlog.SignatureType.)
type HeadSignatureType = vlog.SignatureType

// The head-signing key algorithms. (Aliases pkg/vlog.Signature*.)
const (
	HeadSignatureEd25519         = vlog.SignatureEd25519
	HeadSignatureECDSAP256SHA256 = vlog.SignatureECDSAP256SHA256
)

// HeadKeyHash returns the signed-note key hash of a head-signing key, which
// a HeadSigner's KeyHash reports. (Aliases pkg/vlog.KeyHash.)
var HeadKeyHash = vlog.KeyHash
