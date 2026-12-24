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

func handleIndexPage(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*index.IndexPageRequest)
	if !ok || r == nil {
		return &InvalidRequestError{Method: "IndexPage"}
	}
	result, err := t.IndexPage(ctx, *r)
	if err != nil {
		return err
	}
	if out, ok := resp.(**index.Page); ok {
		*out = result
	}
	return nil
}
