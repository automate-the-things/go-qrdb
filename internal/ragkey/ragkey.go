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

// Package ragkey builds and reads the KV keys the RAG pipeline stores document
// records and chunk text under. It is the one place they are declared: the
// ingestor and the retriever (pkg/rag) and the RAG service (pkg/service) all
// use it.
//
// Two layouts exist. Members is this release's; Colon is the previous one's,
// built only until every member of the cluster supports Members. The RAG
// service picks the layout once per call and hands it down in the context, so
// a call never writes part of a document in one layout and part in the other.
package ragkey

import (
	"context"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// root starts every RAG key, in either layout.
const root = "rag:"

// The third member of a Members key tells a document's record from its chunks.
const (
	recordMember = "record"
	chunkMember  = "chunk"
)

// recordSuffix ends a Colon record key, where a chunk key has its number.
const recordSuffix = ":meta"

// Layout is one way of composing the keys.
type Layout uint8

const (
	// Members composes a key of index.EncodeCompoundValue string members:
	// namespace, document ID, then "record", or "chunk" and the chunk's
	// decimal number. Each member ends with its own end mark, so two
	// documents never share a key, whatever characters their names hold. A
	// zero byte in a name is written as textZero, so the key of a name that is
	// valid UTF-8 is valid UTF-8 too.
	Members Layout = iota

	// Colon joins the parts with colons: rag:{namespace}:{document}:meta and
	// rag:{namespace}:{document}:{number}. Document "b:c" of namespace "a"
	// and document "c" of namespace "a:b" share their keys in it.
	Colon
)

// Other returns the layout that is not l: the one a document stored before, or
// through a member that had not yet seen, the change of layout has its keys in.
func (l Layout) Other() Layout {
	if l == Colon {
		return Members
	}
	return Colon
}

// Shared reports whether another namespace and document ID can have this
// document's keys. In the Colon layout that is every pair with a colon in
// either name, since the joined text can then be divided in more than one
// place; a key found there does not tell whose it is. In the Members layout
// no two documents share a key.
func (l Layout) Shared(namespace, documentID string) bool {
	return l == Colon && (strings.Contains(namespace, ":") || strings.Contains(documentID, ":"))
}

type layoutKey struct{}

// WithLayout returns ctx carrying the layout for the RAG call made under it.
func WithLayout(ctx context.Context, l Layout) context.Context {
	return context.WithValue(ctx, layoutKey{}, l)
}

// FromContext returns the layout WithLayout put in ctx, or Members.
func FromContext(ctx context.Context) Layout {
	l, _ := ctx.Value(layoutKey{}).(Layout)
	return l
}

// The pairs a zero byte starts in an encoded member. The encoder writes a zero
// byte of a name as encodedZero, which is not valid UTF-8, and a generic list
// or scan carries its keys as protobuf strings, which have to be: a Members key
// has textZero in its place. endMark ends a member.
const (
	endMark     = "\x00\x00"
	encodedZero = "\x00\xff"
	textZero    = "\x00\x01"
)

// toText and fromText exchange encodedZero and textZero. Both step over an end
// mark whole, so its second byte is never read as the start of a pair.
var (
	toText   = strings.NewReplacer(endMark, endMark, encodedZero, textZero)
	fromText = strings.NewReplacer(endMark, endMark, textZero, encodedZero)
)

// members returns the Members key, or key prefix, of the given parts.
func members(parts ...string) string {
	values := make([][]byte, len(parts))
	for i, p := range parts {
		values[i] = []byte(p)
	}
	return root + toText.Replace(string(index.EncodeCompoundValue(values, nil)))
}

// splitMembers returns the first n members of rest, a Members key without what
// precedes them, or fewer when rest does not hold as many. It does not refuse a
// malformed key: the caller builds the key again and compares.
func splitMembers(rest string, n int) []string {
	types := make([]index.IndexValueType, n)
	for i := range types {
		types[i] = index.IndexValueTypeString
	}
	values := index.DecodeCompoundValue([]byte(fromText.Replace(rest)), types)
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = string(v)
	}
	return parts
}

// NamespacePrefix returns the prefix of every key of the namespace.
func (l Layout) NamespacePrefix(namespace string) string {
	if l == Colon {
		return root + namespace + ":"
	}
	return members(namespace)
}

// Record returns the key of the document's record.
func (l Layout) Record(namespace, documentID string) string {
	if l == Colon {
		return l.NamespacePrefix(namespace) + documentID + recordSuffix
	}
	return members(namespace, documentID, recordMember)
}

// IsRecord reports whether key, a RAG key of this layout, is the key of a
// document's record.
func (l Layout) IsRecord(key string) bool {
	if l == Colon {
		return strings.HasSuffix(key, recordSuffix)
	}
	rest, ok := strings.CutPrefix(key, root)
	if !ok {
		return false
	}
	parts := splitMembers(rest, 3)
	return len(parts) == 3 && l.Record(parts[0], parts[1]) == key
}

// RecordDocument returns the ID of the document whose record key is stored
// under, and false when key is not a record key of the namespace.
func (l Layout) RecordDocument(key, namespace string) (string, bool) {
	rest, ok := strings.CutPrefix(key, l.NamespacePrefix(namespace))
	if !ok {
		return "", false
	}
	if l == Colon {
		return strings.CutSuffix(rest, recordSuffix)
	}
	parts := splitMembers(rest, 1)
	if len(parts) == 0 {
		return "", false
	}
	// Building the key again refuses a chunk key and a malformed one.
	documentID := parts[0]
	if l.Record(namespace, documentID) != key {
		return "", false
	}
	return documentID, true
}

// DocumentPrefix returns the prefix of every key of the document: its record
// and its chunks. In the Colon layout a document whose ID extends this one has
// keys under it too; Record and ChunkNumber tell them apart.
func (l Layout) DocumentPrefix(namespace, documentID string) string {
	if l == Colon {
		return l.ChunkPrefix(namespace, documentID)
	}
	return members(namespace, documentID)
}

// ChunkPrefix returns the prefix of every chunk key of the document.
func (l Layout) ChunkPrefix(namespace, documentID string) string {
	if l == Colon {
		return l.NamespacePrefix(namespace) + documentID + ":"
	}
	return members(namespace, documentID, chunkMember)
}

// Chunk returns the key of the text of the document's chunk with this number.
func (l Layout) Chunk(namespace, documentID string, number int) string {
	if l == Colon {
		return l.ChunkPrefix(namespace, documentID) + strconv.Itoa(number)
	}
	return members(namespace, documentID, chunkMember, strconv.Itoa(number))
}

// ChunkNumber returns the number of the document's chunk stored under key, and
// false when key is not one Chunk builds for the document. In the Colon layout
// that keeps out a document whose ID extends this one.
func (l Layout) ChunkNumber(key, namespace, documentID string) (int, bool) {
	rest, ok := strings.CutPrefix(key, l.ChunkPrefix(namespace, documentID))
	if !ok {
		return 0, false
	}
	if l != Colon {
		parts := splitMembers(rest, 1)
		if len(parts) == 0 {
			return 0, false
		}
		rest = parts[0]
	}
	number, err := strconv.Atoi(rest)
	if err != nil || number < 0 || l.Chunk(namespace, documentID, number) != key {
		return 0, false
	}
	return number, true
}
