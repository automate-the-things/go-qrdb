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

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// namespacedIndexService wraps an IndexServicer so that index names are
// transparently prefixed with the composite (tenant, db) namespace (isolating
// each database's index catalog) and stripped from listings. The entry keys
// returned by Query, Scan and Page are the keys of the indexed documents, which are
// stored under the same namespace prefix when written through the namespaced
// KV/MVCC services, so those returned keys also have the prefix stripped.
type namespacedIndexService struct {
	dbGuard
	inner  service.IndexServicer
	prefix string

	// positionScope starts every page position this view hands out, and a
	// position without it is refused. It is set only for a dedicated
	// database, whose empty prefix leaves nothing in the inner position to
	// tell its index from another database's index of the same name
	// (dedicatedPositionScope).
	positionScope []byte
}

// Compile-time interface check.
var _ service.IndexServicer = (*namespacedIndexService)(nil)

// newNamespacedIndexService creates an IndexServicer that prefixes all index
// names with the given composite namespace prefix.
func newNamespacedIndexService(inner service.IndexServicer, prefix string) *namespacedIndexService {
	return &namespacedIndexService{inner: inner, prefix: prefix}
}

// dedicatedPositionScope returns the bytes that identify a database with a
// shard of its own in its page positions: owner, name and shard. The shard is
// the database's incarnation, so a database created again under the name
// refuses the positions of the one before it.
func dedicatedPositionScope(tenantID, db string, shardID uint64) []byte {
	if db == "" {
		db = tenant.DefaultDatabase
	}
	scope := binary.AppendUvarint(nil, uint64(len(tenantID)))
	scope = append(scope, tenantID...)
	scope = binary.AppendUvarint(scope, uint64(len(db)))
	scope = append(scope, db...)
	return binary.BigEndian.AppendUint64(scope, shardID)
}

// scopePosition returns the position the caller receives for an inner one.
// The nil position of a last page stays nil.
func (s *namespacedIndexService) scopePosition(pos []byte) []byte {
	if pos == nil || len(s.positionScope) == 0 {
		return pos
	}
	return append(bytes.Clone(s.positionScope), pos...)
}

// unscopePosition reverses scopePosition. A position this view did not hand
// out becomes foreignPosition, so the inner service still answers a limit out
// of range or a missing index first, as it does for every other database.
func (s *namespacedIndexService) unscopePosition(pos []byte) []byte {
	if pos == nil {
		return nil
	}
	inner, ok := bytes.CutPrefix(pos, s.positionScope)
	if !ok {
		return []byte{foreignPosition}
	}
	return inner
}

// foreignPosition is a page position no index issues: a position starts with
// its layout, which is never zero, and has more than one byte.
const foreignPosition = 0

// stripByteSlices removes the namespace prefix from every entry key.
func (s *namespacedIndexService) stripByteSlices(keys [][]byte) [][]byte {
	if keys == nil {
		return nil
	}
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = stripBytePrefix(k, s.prefix)
	}
	return out
}

// CreateIndex creates a secondary index under the prefixed name.
func (s *namespacedIndexService) CreateIndex(ctx context.Context, name, fieldName string, config index.IndexConfig) error {
	ctx = s.scope(ctx)
	return s.unscopeOwnership(s.inner.CreateIndex(ctx, s.prefix+name, fieldName, config), name)
}

// DropIndex removes a secondary index by prefixed name.
func (s *namespacedIndexService) DropIndex(ctx context.Context, name string) error {
	ctx = s.scope(ctx)
	return s.inner.DropIndex(ctx, s.prefix+name)
}

// DropOwnedIndex removes a secondary index by prefixed name when it is
// recorded under owner.
func (s *namespacedIndexService) DropOwnedIndex(ctx context.Context, name, owner string) error {
	ctx = s.scope(ctx)
	return s.unscopeOwnership(s.inner.DropOwnedIndex(ctx, s.prefix+name, owner), name)
}

// unscopeOwnership reports an ownership refusal under the name the caller
// used. The inner service saw the namespaced name, and the namespace is this
// wrapper's detail, not the caller's.
func (s *namespacedIndexService) unscopeOwnership(err error, name string) error {
	var own *index.OwnershipError
	if !errors.As(err, &own) {
		return err
	}
	return &index.OwnershipError{Name: name, Owner: own.Owner, Requested: own.Requested}
}

// unscopeNotFound rewrites a missing-index error's name from the internal
// prefixed form back to the name the caller asked for, so the namespace prefix
// does not leak into a client-visible message.
func (s *namespacedIndexService) unscopeNotFound(err error, name string) error {
	var inf *service.IndexNotFoundError
	if !errors.As(err, &inf) {
		return err
	}
	return &service.IndexNotFoundError{Name: name}
}

// unscopeReadError reports a failed index read under the name the caller
// used. A malformed numeric bound keeps its operation, value and cause, and
// is returned without the error that wrapped it, whose text holds the
// prefixed name.
func (s *namespacedIndexService) unscopeReadError(err error, name string) error {
	var bound *index.InvalidNumericBoundError
	if errors.As(err, &bound) {
		return &index.InvalidNumericBoundError{IndexName: name, Op: bound.Op, Value: bound.Value, Err: bound.Err}
	}
	return s.unscopeNotFound(err, name)
}

// Query returns the entry keys matching value in the prefixed index, with the
// namespace prefix stripped from the returned keys.
func (s *namespacedIndexService) Query(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	keys, err := s.inner.Query(ctx, s.prefix+indexName, value)
	if err != nil {
		return nil, s.unscopeNotFound(err, indexName)
	}
	return s.stripByteSlices(keys), nil
}

// Scan returns entries in the prefixed index with values in [start, end). The
// namespace prefix is stripped from the returned entry keys.
func (s *namespacedIndexService) Scan(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	result, err := s.inner.Scan(ctx, s.prefix+indexName, start, end)
	if err != nil {
		return nil, s.unscopeReadError(err, indexName)
	}
	out := make(map[string][][]byte, len(result))
	for value, keys := range result {
		out[value] = s.stripByteSlices(keys)
	}
	return out, nil
}

// Page returns one page of the prefixed index, with the namespace prefix
// stripped from the entry keys. A position belongs to the database that
// returned it: under a prefix it names the prefixed index, and a dedicated
// database adds its positionScope, so another database's index of the same
// name refuses it.
func (s *namespacedIndexService) Page(ctx context.Context, req index.IndexPageRequest) (*index.Page, error) {
	name := req.IndexName
	req.IndexName = s.prefix + name
	req.After = s.unscopePosition(req.After)
	page, err := s.inner.Page(ctx, req)
	if err != nil {
		return nil, s.unscopePageError(err, name)
	}
	out := &index.Page{Position: s.scopePosition(page.Position), More: page.More}
	if page.Entries != nil {
		out.Entries = make([]index.PageEntry, len(page.Entries))
	}
	for i, e := range page.Entries {
		out.Entries[i] = index.PageEntry{Value: e.Value, Key: stripBytePrefix(e.Key, s.prefix)}
	}
	return out, nil
}

// unscopePageError reports a page refusal under the name the caller used. A
// reason may quote another index of the namespace, whose name loses the
// prefix too. The refusal is returned without the error that wrapped it,
// whose text holds the prefixed name.
func (s *namespacedIndexService) unscopePageError(err error, name string) error {
	var pos *index.InvalidPagePositionError
	if errors.As(err, &pos) {
		return &index.InvalidPagePositionError{IndexName: name}
	}
	var uns *index.PageUnsupportedError
	if errors.As(err, &uns) {
		// Reasons quote index names with %q, so match the prefix as quoted.
		quoted := strings.TrimSuffix(strconv.Quote(s.prefix), `"`)
		return &index.PageUnsupportedError{IndexName: name, Reason: strings.ReplaceAll(uns.Reason, quoted, `"`)}
	}
	return s.unscopeReadError(err, name)
}

// ListIndexes returns the names of all indexes within the namespace, with the
// namespace prefix stripped.
func (s *namespacedIndexService) ListIndexes(ctx context.Context) ([]string, error) {
	names, err := s.inner.ListIndexes(ctx)
	if err != nil {
		return nil, err
	}
	scoped := make([]string, 0, len(names))
	for _, n := range names {
		if len(n) >= len(s.prefix) && n[:len(s.prefix)] == s.prefix {
			scoped = append(scoped, n[len(s.prefix):])
		}
	}
	return scoped, nil
}
