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
	// documents never share a key, whatever characters their names hold.
	Members Layout = iota

	// Colon joins the parts with colons: rag:{namespace}:{document}:meta and
	// rag:{namespace}:{document}:{number}. Document "b:c" of namespace "a"
	// and document "c" of namespace "a:b" share their keys in it.
	Colon
)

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

// members returns the Members key, or key prefix, of the given parts.
func members(parts ...string) string {
	values := make([][]byte, len(parts))
	for i, p := range parts {
		values[i] = []byte(p)
	}
	return root + string(index.EncodeCompoundValue(values, nil))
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
	parts := index.DecodeCompoundValue([]byte(rest), []index.IndexValueType{index.IndexValueTypeString})
	if len(parts) == 0 {
		return "", false
	}
	// Building the key again refuses a chunk key and a malformed one.
	documentID := string(parts[0])
	if l.Record(namespace, documentID) != key {
		return "", false
	}
	return documentID, true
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
		parts := index.DecodeCompoundValue([]byte(rest), []index.IndexValueType{index.IndexValueTypeString})
		if len(parts) == 0 {
			return 0, false
		}
		rest = string(parts[0])
	}
	number, err := strconv.Atoi(rest)
	if err != nil || number < 0 || l.Chunk(namespace, documentID, number) != key {
		return 0, false
	}
	return number, true
}
