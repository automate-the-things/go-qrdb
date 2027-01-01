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

package vlogwire

import "github.com/jeremyhahn/go-qrdb/pkg/vlog"

// The requests below are the JSON a QUIC vlog.* payload, an MCP qrdb_vlog_*
// tool call and a REST /vlog/* write body carry, and the arguments of the
// SDK's VlogClient. Each names a log within the request's database, in the
// caller's own tenant: no request names a tenant.

// LogRequest names a log: the sign-head request.
type LogRequest struct {
	Log string `json:"log"`
}

// CreateRequest creates a log. SigningKeyType is empty for a log with no
// head-signing key. Cosigners are the keys whose cosignatures the log accepts
// and CosignThreshold the number of their parties that make a checkpoint
// cosigned; a log without cosigners names neither.
type CreateRequest struct {
	Log               string             `json:"log"`
	Origin            string             `json:"origin,omitempty"`
	VerifierKeys      []string           `json:"verifier_keys,omitempty"`
	AllowExpireBodies bool               `json:"allow_expire_bodies,omitempty"`
	SigningKeyType    vlog.SignatureType `json:"signing_key_type,omitempty"`
	Cosigners         []vlog.CosignerKey `json:"cosigners,omitempty"`
	CosignThreshold   int                `json:"cosign_threshold,omitempty"`
}

// ListRequest lists the logs of the request's database.
type ListRequest struct{}

// AppendRequest appends entries to a log.
type AppendRequest struct {
	Log     string   `json:"log"`
	Entries [][]byte `json:"entries"`
}

// GetRequest reads up to Limit entries from index From; a zero Limit asks
// for the service's default.
type GetRequest struct {
	Log   string `json:"log"`
	From  uint64 `json:"from"`
	Limit int    `json:"limit,omitempty"`
}

// InclusionRequest asks for the proof that leaf Index is in the tree of
// Size leaves.
type InclusionRequest struct {
	Log   string `json:"log"`
	Index uint64 `json:"index"`
	Size  uint64 `json:"size"`
}

// ConsistencyRequest asks for the proof that the tree of Size1 leaves is a
// prefix of the tree of Size2.
type ConsistencyRequest struct {
	Log   string `json:"log"`
	Size1 uint64 `json:"size1"`
	Size2 uint64 `json:"size2"`
}

// HeadRequest reads a log's head. Cosigned asks for the newest checkpoint that
// meets the log's cosigner threshold in place of the latest one.
type HeadRequest struct {
	Log      string `json:"log"`
	Cosigned bool   `json:"cosigned,omitempty"`
}

// AddCosignaturesRequest hands a log cosignatures of one checkpoint:
// Checkpoint is the checkpoint's signed note with the cosigners' lines.
type AddCosignaturesRequest struct {
	Log        string `json:"log"`
	Checkpoint []byte `json:"checkpoint"`
}

// WatchCreateRequest starts the node's watch of another log, named by its
// Origin. LogKeyName and LogKeys, PKIX DER, are what the log signs its
// checkpoints with. The node makes a key for each of Cosigners, so only their
// Name and Type are read, ml-dsa-44 for no type.
type WatchCreateRequest struct {
	Origin     string               `json:"origin"`
	LogKeyName string               `json:"log_key_name"`
	LogKeys    [][]byte             `json:"log_keys"`
	Cosigners  []vlog.WatchCosigner `json:"cosigners"`
}

// Watch converts the request to the watch it asks for.
func (r WatchCreateRequest) Watch() vlog.Watch {
	return vlog.Watch{Origin: r.Origin, LogKeyName: r.LogKeyName, LogKeys: r.LogKeys, Cosigners: r.Cosigners}
}

// WatchListRequest lists the caller's tenant's watches.
type WatchListRequest struct{}

// WatchDeleteRequest ends the watch of the log of Origin.
type WatchDeleteRequest struct {
	Origin string `json:"origin"`
}

// CosignRequest asks the node to cosign Checkpoint, a signed checkpoint of a
// log it watches. OldSize is the size the caller believes the node cosigned
// last, 0 for none, and Consistency the proof from that size.
type CosignRequest struct {
	Checkpoint  []byte   `json:"checkpoint"`
	OldSize     uint64   `json:"old_size,omitempty"`
	Consistency [][]byte `json:"consistency,omitempty"`
}

// RotateKeyRequest rotates a log's head-signing key to a new key of
// SigningKeyType.
type RotateKeyRequest struct {
	Log            string             `json:"log"`
	SigningKeyType vlog.SignatureType `json:"signing_key_type"`
}

// ExpireRequest expires the bodies of the entries before index Cutoff.
type ExpireRequest struct {
	Log    string `json:"log"`
	Cutoff uint64 `json:"cutoff"`
}
