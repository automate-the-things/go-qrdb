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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// IndexPage reads one page of an index by delegating to the injected
// IndexServicer, under the permission index:scan. It returns at most req.Limit
// entries, in value then key order. While the page's More is true, pass its
// Position as After to read the next one; a page may hold fewer entries than
// the limit, or none, while more follow.
//
// errors.As finds a refusal by type: *index.PageLimitError,
// *index.InvalidPagePositionError, *index.PageUnsupportedError, and
// *transport.IndexNotFoundError when the index does not exist.
func (t *Transport) IndexPage(ctx context.Context, req index.IndexPageRequest) (*index.Page, error) {
	ctx, err := t.admit(ctx, "IndexPage")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "IndexPage"); err != nil {
		return nil, err
	}
	if t.indexSvc == nil {
		return nil, &NilServiceError{Service: "IndexServicer"}
	}
	page, err := t.indexSvc.Page(ctx, req)
	if err != nil {
		return nil, translateError(err)
	}
	return page, nil
}

// handleIndexPage dispatches an IndexPage request. resp is where the page
// goes: a **index.Page, or an untyped nil to discard it. Any other
// destination, a nil **index.Page included, is refused before the read, since
// the caller would otherwise take a page it never received for an empty one.
func handleIndexPage(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*index.IndexPageRequest)
	if !ok || r == nil {
		return &InvalidRequestError{Method: "IndexPage"}
	}
	out, ok := resp.(**index.Page)
	if resp != nil && (!ok || out == nil) {
		return &InvalidRequestError{Method: "IndexPage"}
	}
	result, err := t.IndexPage(ctx, *r)
	if err != nil {
		return err
	}
	if out != nil {
		*out = result
	}
	return nil
}
