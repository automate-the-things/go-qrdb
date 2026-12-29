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

// Package vlogwire is the verifiable log's JSON wire: the requests and
// results REST, QUIC, MCP and the SDK carry, and the conversion of pkg/vlog
// values to them. It is the one shape the JSON transports share, so they
// cannot drift apart. It lives in the SDK, as policywire does, because the
// servers and the SDK's clients both import it, and it depends on pkg/vlog
// alone, so a lean SDK embedder compiles no API package. Byte fields (entry bodies, hashes, roots, signatures, checkpoints,
// public keys) encode as base64 under encoding/json's []byte rule. Error
// classification is not here: log errors are rows in pkg/api/errclass, like
// every other condition.
package vlogwire

import "github.com/jeremyhahn/go-qrdb/pkg/vlog"

// HeadKey is a log's head-signing public key. The provider's key reference
// is not part of it: it names the key inside the provider and is no use to
// a verifier.
type HeadKey struct {
	Version   uint32 `json:"version"`
	PublicKey []byte `json:"public_key"`
}

// CreateResult is a created log's identity and its first head-signing key.
type CreateResult struct {
	TenantID string   `json:"tenant_id"`
	Database string   `json:"database"`
	Log      string   `json:"log"`
	Key      *HeadKey `json:"key,omitempty"`
}

// ListResult is the names of a database's logs.
type ListResult struct {
	Logs []string `json:"logs"`
}

// AppendResult is the index of the first entry appended and how many were.
type AppendResult struct {
	FirstIndex uint64 `json:"first_index"`
	Count      int    `json:"count"`
}

// Entry is one log entry. An expired entry carries no body.
type Entry struct {
	Index   uint64 `json:"index"`
	Body    []byte `json:"body,omitempty"`
	Expired bool   `json:"expired,omitempty"`
}

// GetResult is a run of consecutive entries.
type GetResult struct {
	Entries []Entry `json:"entries"`
}

// InclusionProof is an RFC 9162 inclusion proof: the leaf at Index is in
// the tree of Size leaves.
type InclusionProof struct {
	Index  uint64   `json:"index"`
	Size   uint64   `json:"size"`
	Hashes [][]byte `json:"hashes"`
}

// ConsistencyProof is an RFC 9162 consistency proof: the tree of Size1
// leaves is a prefix of the tree of Size2 leaves.
type ConsistencyProof struct {
	Size1  uint64   `json:"size1"`
	Size2  uint64   `json:"size2"`
	Hashes [][]byte `json:"hashes"`
}

// Head is a log's current tree head and the checkpoint asked for, with the
// cosignature lines stored with it. Report is what those lines amount to, nil
// for a log with no cosigners.
type Head struct {
	Size           uint64        `json:"size"`
	Root           []byte        `json:"root"`
	BodiesFrom     uint64        `json:"bodies_from"`
	Checkpoint     []byte        `json:"checkpoint,omitempty"`
	CheckpointSize uint64        `json:"checkpoint_size"`
	Report         *CosignReport `json:"report,omitempty"`
}

// Cosignature is one verified cosignature: the cosigner's name and the POSIX
// time, in seconds, it signed at.
type Cosignature struct {
	Cosigner  string `json:"cosigner"`
	Timestamp uint64 `json:"timestamp"`
}

// CosignReport is what the cosignatures of the checkpoint of Size and Root
// amount to: which cosigners signed, the number of parties the log asks for,
// and whether that many signed with every key they have. Size and Root are
// zero when there is no checkpoint.
type CosignReport struct {
	Size         uint64        `json:"size"`
	Root         []byte        `json:"root,omitempty"`
	Cosignatures []Cosignature `json:"cosignatures"`
	Threshold    int           `json:"threshold"`
	Cosigned     bool          `json:"cosigned"`
}

// AddCosignaturesResult is the checkpoint as the log now stores it and the
// report on every cosignature it has.
type AddCosignaturesResult struct {
	Checkpoint []byte       `json:"checkpoint"`
	Report     CosignReport `json:"report"`
}

// WatchListResult is a tenant's watches in the order of their origins.
type WatchListResult struct {
	Watches []vlog.Watch `json:"watches"`
}

// WatchDeleteResult answers the end of a watch.
type WatchDeleteResult struct{}

// CosignResult is the node's cosignature lines, to be appended to the
// checkpoint they are over.
type CosignResult struct {
	Signatures []byte `json:"signatures"`
}

// SignHeadResult is a signed tree head, carrying its signature type, and
// its checkpoint as a C2SP signed note.
type SignHeadResult struct {
	Head       vlog.SignedHead `json:"head"`
	Checkpoint []byte          `json:"checkpoint"`
}

// RotateKeyResult is the head-signing key a rotation appended to the log's
// verifier keys, which signs every head from then on.
type RotateKeyResult struct {
	Key HeadKey `json:"key"`
}

// ExpireResult is how many entry bodies an expiry removed.
type ExpireResult struct {
	Expired uint64 `json:"expired"`
}

// Key converts a head-signing key.
func Key(k vlog.HeadKey) HeadKey {
	return HeadKey{Version: k.Version, PublicKey: k.PublicKey}
}

// Create converts a created log's identity and its first head-signing key,
// nil for a log with no head-signing key.
func Create(id vlog.LogID, key *vlog.HeadKey) *CreateResult {
	out := &CreateResult{TenantID: id.TenantID, Database: id.Database, Log: id.Log}
	if key != nil {
		k := Key(*key)
		out.Key = &k
	}
	return out
}

// List converts a database's logs. Logs is never nil, so a database with no
// logs encodes as an empty list rather than null.
func List(ids []vlog.LogID) *ListResult {
	logs := make([]string, len(ids))
	for i, id := range ids {
		logs[i] = id.Log
	}
	return &ListResult{Logs: logs}
}

// Get converts a run of entries. Entries is never nil.
func Get(es []vlog.Entry) *GetResult {
	entries := make([]Entry, len(es))
	for i, e := range es {
		entries[i] = Entry{Index: e.Index, Body: e.Body, Expired: e.Expired}
	}
	return &GetResult{Entries: entries}
}

// HeadOf converts a tree head and the report on its checkpoint, nil for a log
// with no cosigners.
func HeadOf(h vlog.Head, report *vlog.CosignReport) *Head {
	out := &Head{Size: h.Size, Root: h.Root, BodiesFrom: h.BodiesFrom, Checkpoint: h.Checkpoint, CheckpointSize: h.CheckpointSize}
	if report != nil {
		r := Report(*report)
		out.Report = &r
	}
	return out
}

// Report converts a cosignature report. Cosignatures is never nil.
func Report(r vlog.CosignReport) CosignReport {
	out := CosignReport{Size: r.Size, Root: r.Root, Cosignatures: make([]Cosignature, len(r.Cosignatures)), Threshold: r.Threshold, Cosigned: r.Cosigned}
	for i, c := range r.Cosignatures {
		out.Cosignatures[i] = Cosignature{Cosigner: c.Cosigner, Timestamp: c.Timestamp}
	}
	return out
}

// WatchList converts a tenant's watches. Watches is never nil.
func WatchList(ws []vlog.Watch) *WatchListResult {
	if ws == nil {
		ws = []vlog.Watch{}
	}
	return &WatchListResult{Watches: ws}
}
