//go:build qrdb_fts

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

// Package fts provides full-text search for QRDB entities. It implements
// a custom inverted index on top of storage.Storage so that FTS data
// participates in Raft replication and is stored alongside entity data.
//
// Build with -tags qrdb_fts to include FTS support. Without the tag,
// a no-op stub is compiled instead.
package fts

import (
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// FTSIndex provides full-text search capabilities for a named entity field.
// It wraps an InvertedIndex with a higher-level API suitable for DAO integration.
type FTSIndex struct {
	index *InvertedIndex
}

// FTSOption configures an FTSIndex.
type FTSOption func(*ftsConfig)

type ftsConfig struct {
	analyzer *Analyzer
}

// WithAnalyzer sets a custom analyzer for the FTS index.
func WithAnalyzer(a *Analyzer) FTSOption {
	return func(c *ftsConfig) {
		c.analyzer = a
	}
}

// NewFTSIndex creates a full-text search index backed by the given storage.
// The name uniquely identifies this FTS index (e.g., "messages.Body").
func NewFTSIndex(store storage.Storage, name string, opts ...FTSOption) *FTSIndex {
	cfg := &ftsConfig{}
	for _, opt := range opts {
		opt(cfg)
	}
	return &FTSIndex{
		index: NewInvertedIndex(store, name, cfg.analyzer),
	}
}

// IndexDocument indexes a text document associated with an entity key.
// Any previous index entries for this entity are replaced.
func (f *FTSIndex) IndexDocument(entityKey []byte, text string) error {
	return f.index.Index(entityKey, text)
}

// RemoveDocument removes all index entries for an entity key.
func (f *FTSIndex) RemoveDocument(entityKey []byte) error {
	return f.index.Remove(entityKey)
}

// Search finds entity keys matching the query using AND semantics
// (all query terms must appear in the document).
func (f *FTSIndex) Search(query string) ([][]byte, error) {
	return f.index.Search(query)
}

// SearchOr finds entity keys matching the query using OR semantics
// (any query term may appear in the document).
func (f *FTSIndex) SearchOr(query string) ([][]byte, error) {
	return f.index.SearchOr(query)
}

// Available reports whether FTS is compiled into this build.
func Available() bool {
	return true
}
