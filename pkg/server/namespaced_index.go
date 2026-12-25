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

package server

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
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
}

// Compile-time interface check.
var _ service.IndexServicer = (*namespacedIndexService)(nil)

// newNamespacedIndexService creates an IndexServicer that prefixes all index
// names with the given composite namespace prefix.
func newNamespacedIndexService(inner service.IndexServicer, prefix string) *namespacedIndexService {
	return &namespacedIndexService{inner: inner, prefix: prefix}
}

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
		return nil, s.unscopeNotFound(err, indexName)
	}
	out := make(map[string][][]byte, len(result))
	for value, keys := range result {
		out[value] = s.stripByteSlices(keys)
	}
	return out, nil
}

// Page returns one page of the prefixed index, with the namespace prefix
// stripped from the entry keys. The position is passed through both ways as
// the index issued it: it names the prefixed index, so another database's
// index of the same name refuses it.
func (s *namespacedIndexService) Page(ctx context.Context, req index.IndexPageRequest) (*index.Page, error) {
	name := req.IndexName
	req.IndexName = s.prefix + name
	page, err := s.inner.Page(ctx, req)
	if err != nil {
		return nil, s.unscopePageError(err, name)
	}
	out := &index.Page{Position: page.Position, More: page.More}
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
	return s.unscopeNotFound(err, name)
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
